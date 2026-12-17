/* monitor_node.cpp */
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <vector>

#include "ament_index_cpp/get_package_share_directory.hpp"
#include "nlohmann/json.hpp"
#include "rclcpp/generic_subscription.hpp"
#include "rclcpp/rclcpp.hpp"
#include "rclcpp/serialized_message.hpp"
#include "std_msgs/msg/string.hpp"

using json = nlohmann::json;

class MonitorNode : public rclcpp::Node
{
public:
  MonitorNode() : Node("monitor_node")
  {
    // パラメータ宣言（再ビルドなしで周期や送信先を変更可能）
    this->declare_parameter<std::string>("config_path", "");
    this->declare_parameter<double>("send_rate_hz", 1.0);
    this->declare_parameter<int>("target_port", 5006);
    this->declare_parameter<std::string>("target_ip", "");
    this->declare_parameter<std::string>("client_ip_topic", "/unity_client_ip");
    this->declare_parameter<bool>("debug_log", false);

    send_rate_hz_ = this->get_parameter("send_rate_hz").as_double();
    if (send_rate_hz_ <= 0.0) {
      RCLCPP_WARN(this->get_logger(), "send_rate_hz must be > 0. Fallback to 1.0 Hz");
      send_rate_hz_ = 1.0;
    }

    target_port_ = this->get_parameter("target_port").as_int();
    if (target_port_ < 1 || target_port_ > 65535) {
      throw std::runtime_error("Invalid target_port: " + std::to_string(target_port_));
    }

    client_ip_topic_ = this->get_parameter("client_ip_topic").as_string();
    debug_log_ = this->get_parameter("debug_log").as_bool();

    // 正本JSON読み込み・バリデーション
    load_config();

    // UDP送信用ソケット作成
    udp_sock_ = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_sock_ < 0) {
      throw std::runtime_error(std::string("socket() failed: ") + std::strerror(errno));
    }

    // パラメータで初期IPが指定されていれば反映（単体テスト用）
    const std::string init_ip = this->get_parameter("target_ip").as_string();
    if (!init_ip.empty()) {
      update_target_ip(init_ip);
    }

    // udp_joy_node が流すスマホIPを受け取る
    ip_sub_ = this->create_subscription<std_msgs::msg::String>(
      client_ip_topic_, 10,
      [this](const std_msgs::msg::String & msg) {
        update_target_ip(msg.data);
      });

    // JSON登録トピックをGenericSubscriptionで購読（中身は解析しない）
    setup_topic_subscriptions();

    // 送信タイマー（既定 1.0 Hz = 1000 ms）
    const int64_t interval_ms =
      std::max<int64_t>(1, static_cast<int64_t>(std::llround(1000.0 / send_rate_hz_)));
    timer_ = this->create_wall_timer(
      std::chrono::milliseconds(interval_ms),
      [this]() { check_and_send(); });

    RCLCPP_INFO(
      this->get_logger(),
      "Monitor started: schema_id=%u, nodes=%zu (max %d/%zuB), topics=%zu (max %d/%zuB), "
      "packet=%zuB, rate=%.2fHz (%ldms), port=%d",
      static_cast<unsigned>(schema_id_),
      nodes_.size(), max_nodes_, node_bytes_,
      topics_.size(), max_topics_, topic_bytes_,
      packet_size_, send_rate_hz_, static_cast<long>(interval_ms), target_port_);
  }

  ~MonitorNode() override
  {
    if (udp_sock_ >= 0) {
      close(udp_sock_);
      udp_sock_ = -1;
    }
  }

private:
  static constexpr uint8_t MAGIC_BYTE = 0x53;  // 'S' (操縦用 0x4B 'K' と区別)

  struct NodeEntry
  {
    int id = 0;
    std::string name;
    std::string label;
  };

  struct TopicEntry
  {
    int id = 0;
    std::string name;
    std::string type;
    std::string pub_node;
    std::vector<std::string> sub_nodes;
    int64_t timeout_ms = 0;

    bool has_received = false;
    std::chrono::steady_clock::time_point last_rx_time{};
    rclcpp::GenericSubscription::SharedPtr sub;
  };

  static std::string make_full_name(const std::string & ns, const std::string & name)
  {
    if (!name.empty() && name.front() == '/') {
      return name;
    }
    std::string norm_ns = ns.empty() ? "/" : ns;
    if (norm_ns.front() != '/') {
      norm_ns = "/" + norm_ns;
    }
    if (norm_ns.back() != '/') {
      norm_ns.push_back('/');
    }
    return norm_ns + name;
  }

  static void set_bit(std::vector<uint8_t> & mask, int id)
  {
    const size_t byte_idx = static_cast<size_t>(id / 8);
    const int bit_idx = id % 8;
    if (byte_idx < mask.size()) {
      mask[byte_idx] |= static_cast<uint8_t>(1u << bit_idx);
    }
  }

  // CRC-8 (多項式 0x07, 初期値 0x00, 反射なし, 最終XOR 0x00)
  // ※Unity (C#) 側も同じ設定で実装すること
  static uint8_t calc_crc8(const uint8_t * data, size_t len)
  {
    uint8_t crc = 0x00;
    for (size_t i = 0; i < len; ++i) {
      crc ^= data[i];
      for (int b = 0; b < 8; ++b) {
        if (crc & 0x80) {
          crc = static_cast<uint8_t>((crc << 1) ^ 0x07);
        } else {
          crc = static_cast<uint8_t>(crc << 1);
        }
      }
    }
    return crc;
  }

  void load_config()
  {
    std::string config_path = this->get_parameter("config_path").as_string();
    if (config_path.empty()) {
      const std::string pkg_share =
        ament_index_cpp::get_package_share_directory("robostate_monitor");
      config_path = pkg_share + "/config/monitor_config.json";
    }

    std::ifstream ifs(config_path);
    if (!ifs.is_open()) {
      throw std::runtime_error("Cannot open JSON config: " + config_path);
    }

    const json cfg = json::parse(ifs);

    const int raw_schema_id = cfg.at("schema_id").get<int>();
    if (raw_schema_id < 1 || raw_schema_id > 255) {
      throw std::runtime_error("schema_id must be in range 1..255");
    }
    schema_id_ = static_cast<uint8_t>(raw_schema_id);

    max_nodes_ = cfg.at("max_nodes").get<int>();
    max_topics_ = cfg.at("max_topics").get<int>();
    if (max_nodes_ < 1 || max_topics_ < 1) {
      throw std::runtime_error("max_nodes and max_topics must be >= 1");
    }

    node_bytes_ = static_cast<size_t>((max_nodes_ + 7) / 8);
    topic_bytes_ = static_cast<size_t>((max_topics_ + 7) / 8);
    if (node_bytes_ > 255 || topic_bytes_ > 255) {
      throw std::runtime_error("node_bytes / topic_bytes must fit in uint8_t (<= 255)");
    }

    packet_size_ = 7 + node_bytes_ + 2 * topic_bytes_;
    if (packet_size_ > 1400) {
      RCLCPP_WARN(
        this->get_logger(),
        "Packet size (%zu bytes) exceeds typical MTU (~1400 bytes)", packet_size_);
    }

    // nodes[] 読み込み・検証
    const auto & nodes_json = cfg.at("nodes");
    if (!nodes_json.is_array()) {
      throw std::runtime_error("'nodes' must be an array");
    }

    std::unordered_set<int> used_node_ids;
    std::unordered_set<std::string> known_node_names;

    for (const auto & item : nodes_json) {
      NodeEntry entry;
      entry.id = item.at("id").get<int>();
      entry.name = item.at("name").get<std::string>();
      entry.label = item.at("label").get<std::string>();

      if (entry.id < 0 || entry.id >= max_nodes_) {
        throw std::runtime_error(
          "node id out of range [0, " + std::to_string(max_nodes_ - 1) + "]: " +
          std::to_string(entry.id));
      }
      if (!used_node_ids.insert(entry.id).second) {
        throw std::runtime_error("duplicate node id: " + std::to_string(entry.id));
      }
      if (entry.name.empty() || entry.name.front() != '/') {
        RCLCPP_WARN(
          this->get_logger(),
          "Node name '%s' should start with '/' to match get_node_names()",
          entry.name.c_str());
      }
      if (!known_node_names.insert(entry.name).second) {
        throw std::runtime_error("duplicate node name: " + entry.name);
      }

      nodes_.push_back(std::move(entry));
    }

    // topics[] 読み込み・検証
    const auto & topics_json = cfg.at("topics");
    if (!topics_json.is_array()) {
      throw std::runtime_error("'topics' must be an array");
    }

    std::unordered_set<int> used_topic_ids;

    for (const auto & item : topics_json) {
      TopicEntry entry;
      entry.id = item.at("id").get<int>();
      entry.name = item.at("name").get<std::string>();
      entry.type = item.at("type").get<std::string>();
      entry.pub_node = item.at("pubNode").get<std::string>();
      entry.timeout_ms = item.at("timeout_ms").get<int64_t>();

      if (entry.id < 0 || entry.id >= max_topics_) {
        throw std::runtime_error(
          "topic id out of range [0, " + std::to_string(max_topics_ - 1) + "]: " +
          std::to_string(entry.id));
      }
      if (!used_topic_ids.insert(entry.id).second) {
        throw std::runtime_error("duplicate topic id: " + std::to_string(entry.id));
      }
      if (entry.timeout_ms < 0) {
        throw std::runtime_error(
          "timeout_ms must be >= 0 for topic: " + entry.name);
      }

      const auto & sub_json = item.at("subNode");
      if (!sub_json.is_array()) {
        throw std::runtime_error("'subNode' must be an array for topic: " + entry.name);
      }
      for (const auto & sn : sub_json) {
        entry.sub_nodes.push_back(sn.get<std::string>());
      }

      if (known_node_names.count(entry.pub_node) == 0) {
        RCLCPP_ERROR(
          this->get_logger(),
          "topic '%s' references unknown pubNode '%s'",
          entry.name.c_str(), entry.pub_node.c_str());
      }
      for (const auto & sn : entry.sub_nodes) {
        if (known_node_names.count(sn) == 0) {
          RCLCPP_ERROR(
            this->get_logger(),
            "topic '%s' references unknown subNode '%s'",
            entry.name.c_str(), sn.c_str());
        }
      }

      topics_.push_back(std::move(entry));
    }

    RCLCPP_INFO(this->get_logger(), "Loaded config: %s", config_path.c_str());
  }

  void setup_topic_subscriptions()
  {
    // Best Effort + Volatile は Reliable / Best Effort 両方の Publisher から受信可能
    const auto qos = rclcpp::QoS(rclcpp::KeepLast(10)).best_effort().durability_volatile();

    for (size_t i = 0; i < topics_.size(); ++i) {
      topics_[i].sub = this->create_generic_subscription(
        topics_[i].name,
        topics_[i].type,
        qos,
        [this, i](std::shared_ptr<rclcpp::SerializedMessage> msg) {
          (void)msg;
          topics_[i].last_rx_time = std::chrono::steady_clock::now();
          topics_[i].has_received = true;
        });
    }
  }

  void update_target_ip(const std::string & ip)
  {
    struct in_addr tmp {};
    if (inet_pton(AF_INET, ip.c_str(), &tmp) != 1) {
      RCLCPP_WARN_THROTTLE(
        this->get_logger(), *this->get_clock(), 5000,
        "Ignored invalid IPv4 address: '%s'", ip.c_str());
      return;
    }
    if (!has_target_ip_ || ip != target_ip_) {
      target_ip_ = ip;
      target_addr_ = {};
      target_addr_.sin_family = AF_INET;
      target_addr_.sin_port = htons(static_cast<uint16_t>(target_port_));
      target_addr_.sin_addr = tmp;
      has_target_ip_ = true;
      RCLCPP_INFO(
        this->get_logger(), "UDP destination updated: %s:%d",
        target_ip_.c_str(), target_port_);
    }
  }

  void check_and_send()
  {
    const auto now = std::chrono::steady_clock::now();

    // 1. ノード稼働確認
    const auto running_vec = this->get_node_names();
    const std::unordered_set<std::string> running_nodes(
      running_vec.begin(), running_vec.end());

    std::vector<uint8_t> node_alive(node_bytes_, 0);
    std::vector<uint8_t> topic_conn(topic_bytes_, 0);
    std::vector<uint8_t> topic_active(topic_bytes_, 0);

    size_t alive_count = 0;
    for (const auto & n : nodes_) {
      if (running_nodes.count(n.name) > 0) {
        set_bit(node_alive, n.id);
        ++alive_count;
      }
    }

    // 2. トピック接続・流量確認（自ノード自身のGenericSubscriptionは除外）
    const std::string self_full_name =
      make_full_name(this->get_namespace(), this->get_name());
    size_t conn_count = 0;
    size_t active_count = 0;

    for (const auto & t : topics_) {
      const auto pubs = this->get_publishers_info_by_topic(t.name);
      const auto subs = this->get_subscriptions_info_by_topic(t.name);

      bool has_pub = false;
      for (const auto & info : pubs) {
        if (make_full_name(info.node_namespace(), info.node_name()) == t.pub_node) {
          has_pub = true;
          break;
        }
      }

      bool has_sub = false;
      for (const auto & info : subs) {
        const std::string full_name =
          make_full_name(info.node_namespace(), info.node_name());
        if (full_name == self_full_name) {
          continue;
        }
        for (const auto & expected_sub : t.sub_nodes) {
          if (full_name == expected_sub) {
            has_sub = true;
            break;
          }
        }
        if (has_sub) {
          break;
        }
      }

      if (has_pub && has_sub) {
        set_bit(topic_conn, t.id);
        ++conn_count;

        bool is_active = false;
        if (t.timeout_ms == 0) {
          // 0: タイムアウト判定なし（接続確認をもって有効扱い）
          is_active = true;
        } else if (t.has_received) {
          const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
              now - t.last_rx_time)
              .count();
          if (elapsed_ms <= t.timeout_ms) {
            is_active = true;
          }
        }

        if (is_active) {
          set_bit(topic_active, t.id);
          ++active_count;
        }
      }
    }

    if (!has_target_ip_) {
      RCLCPP_INFO_THROTTLE(
        this->get_logger(), *this->get_clock(), 5000,
        "Waiting for %s (or target_ip param) | alive=%zu/%zu conn=%zu active=%zu",
        client_ip_topic_.c_str(), alive_count, nodes_.size(), conn_count, active_count);
      return;
    }

    // 3. パケット組み立て（リトルエンディアン）
    std::vector<uint8_t> pkt(packet_size_, 0);
    pkt[0] = MAGIC_BYTE;
    pkt[1] = schema_id_;
    pkt[2] = static_cast<uint8_t>(seq_ & 0xFF);
    pkt[3] = static_cast<uint8_t>((seq_ >> 8) & 0xFF);
    pkt[4] = static_cast<uint8_t>(node_bytes_);
    pkt[5] = static_cast<uint8_t>(topic_bytes_);

    size_t offset = 6;
    std::copy(node_alive.begin(), node_alive.end(), pkt.begin() + offset);
    offset += node_bytes_;
    std::copy(topic_conn.begin(), topic_conn.end(), pkt.begin() + offset);
    offset += topic_bytes_;
    std::copy(topic_active.begin(), topic_active.end(), pkt.begin() + offset);
    offset += topic_bytes_;

    pkt[offset] = calc_crc8(pkt.data(), offset);

    // 4. UDP送信
    const ssize_t sent = sendto(
      udp_sock_, pkt.data(), pkt.size(), 0,
      reinterpret_cast<const struct sockaddr *>(&target_addr_),
      sizeof(target_addr_));
    if (sent < 0) {
      RCLCPP_WARN_THROTTLE(
        this->get_logger(), *this->get_clock(), 3000,
        "sendto(%s:%d) failed: %s",
        target_ip_.c_str(), target_port_, std::strerror(errno));
      return;
    }

    const uint16_t sent_seq = seq_++;
    if (debug_log_) {
      RCLCPP_INFO(
        this->get_logger(),
        "Sent seq=%u (%zdB) -> %s:%d | alive=%zu/%zu conn=%zu active=%zu",
        static_cast<unsigned>(sent_seq), sent, target_ip_.c_str(), target_port_,
        alive_count, nodes_.size(), conn_count, active_count);
    }
  }

  // 設定・パラメータ
  double send_rate_hz_ = 1.0;
  int target_port_ = 5006;
  std::string client_ip_topic_ = "/unity_client_ip";
  bool debug_log_ = false;

  uint8_t schema_id_ = 1;
  int max_nodes_ = 64;
  int max_topics_ = 64;
  size_t node_bytes_ = 8;
  size_t topic_bytes_ = 8;
  size_t packet_size_ = 31;

  std::vector<NodeEntry> nodes_;
  std::vector<TopicEntry> topics_;

  // UDP送信状態
  int udp_sock_ = -1;
  bool has_target_ip_ = false;
  std::string target_ip_;
  struct sockaddr_in target_addr_{};
  uint16_t seq_ = 0;

  rclcpp::Subscription<std_msgs::msg::String>::SharedPtr ip_sub_;
  rclcpp::TimerBase::SharedPtr timer_;
};

int main(int argc, char * argv[])
{
  rclcpp::init(argc, argv);
  try {
    auto node = std::make_shared<MonitorNode>();
    rclcpp::spin(node);
  } catch (const std::exception & e) {
    RCLCPP_FATAL(rclcpp::get_logger("monitor_node"), "Exception: %s", e.what());
  }
  rclcpp::shutdown();
  return 0;
}