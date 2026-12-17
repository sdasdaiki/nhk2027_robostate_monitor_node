#include <chrono>
#include <cstdint>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>

#include "ament_index_cpp/get_package_share_directory.hpp"
#include "nlohmann/json.hpp"
#include "rclcpp/rclcpp.hpp"
#include "sensor_msgs/msg/joy.hpp"
#include "std_msgs/msg/bool.hpp"
#include "std_msgs/msg/string.hpp"
#include "std_msgs/msg/u_int8.hpp"

using json = nlohmann::json;

class MonitorNode : public rclcpp::Node {
public:
  MonitorNode() : Node("monitor_node"), last_joy_time_(this->now()) {
    load_config();

    joy_sub_ = this->create_subscription<sensor_msgs::msg::Joy>(
        "joy", 10,
        [this](const sensor_msgs::msg::Joy & msg) {
          (void)msg;
          last_joy_time_ = this->now();
          has_received_joy_ = true;
        });

    mode_sub_ = this->create_subscription<std_msgs::msg::UInt8>(
        "controller_mode", 10,
        [this](const std_msgs::msg::UInt8 & msg) {
          last_mode_ = msg.data;
        });

    alive_pub_ = this->create_publisher<std_msgs::msg::Bool>("joy_alive", 10);
    status_pub_ = this->create_publisher<std_msgs::msg::String>("system_status", 10);

    timer_ = this->create_wall_timer(
        std::chrono::milliseconds(check_interval_ms_),
        [this]() { check_status(); });

    RCLCPP_INFO(this->get_logger(),
                "Monitor started (timeout=%.2fs, interval=%dms)",
                joy_timeout_sec_, check_interval_ms_);
  }

private:
  void load_config() {
    std::string pkg_share =
        ament_index_cpp::get_package_share_directory("robostate_monitor");
    std::string config_path = pkg_share + "/config/monitor_config.json";

    std::ifstream ifs(config_path);
    if (!ifs.is_open()) {
      throw std::runtime_error("Cannot open JSON config: " + config_path);
    }

    json cfg = json::parse(ifs);

    joy_timeout_sec_ = cfg.value("joy_timeout_sec", 0.5);
    check_interval_ms_ = cfg.value("check_interval_ms", 200);
    if (check_interval_ms_ <= 0) {
      check_interval_ms_ = 200;
    }
    log_to_file_ = cfg.value("log_to_file", false);
    status_log_path_ = cfg.value("status_log_path", "/tmp/monitor_status.json");

    RCLCPP_INFO(this->get_logger(), "Loaded config: %s", config_path.c_str());
  }

  void check_status() {
    bool is_alive = false;
    double elapsed = -1.0;
    std::string state = "waiting";

    if (has_received_joy_) {
      elapsed = (this->now() - last_joy_time_).seconds();
      if (elapsed <= joy_timeout_sec_) {
        is_alive = true;
        state = "ok";
      } else {
        state = "timeout";
        RCLCPP_WARN_THROTTLE(this->get_logger(), *this->get_clock(), 3000,
                             "/joy timeout! last received %.2fs ago", elapsed);
      }
    } else {
      RCLCPP_INFO_THROTTLE(this->get_logger(), *this->get_clock(), 3000,
                           "Waiting for first /joy message...");
    }

    auto alive_msg = std_msgs::msg::Bool();
    alive_msg.data = is_alive;
    alive_pub_->publish(alive_msg);

    json status;
    status["state"] = state;
    status["joy_alive"] = is_alive;
    status["elapsed_sec"] = elapsed;
    status["controller_mode"] = last_mode_;

    auto status_msg = std_msgs::msg::String();
    status_msg.data = status.dump();
    status_pub_->publish(status_msg);

    if (log_to_file_) {
      std::ofstream ofs(status_log_path_);
      if (ofs.is_open()) {
        ofs << status.dump(2) << '\n';
      } else {
        RCLCPP_WARN_THROTTLE(this->get_logger(), *this->get_clock(), 5000,
                             "Failed to write status JSON: %s",
                             status_log_path_.c_str());
      }
    }
  }

  double joy_timeout_sec_ = 0.5;
  int check_interval_ms_ = 200;
  bool log_to_file_ = false;
  std::string status_log_path_ = "/tmp/monitor_status.json";

  bool has_received_joy_ = false;
  rclcpp::Time last_joy_time_;
  uint8_t last_mode_ = 0;

  rclcpp::Subscription<sensor_msgs::msg::Joy>::SharedPtr joy_sub_;
  rclcpp::Subscription<std_msgs::msg::UInt8>::SharedPtr mode_sub_;
  rclcpp::Publisher<std_msgs::msg::Bool>::SharedPtr alive_pub_;
  rclcpp::Publisher<std_msgs::msg::String>::SharedPtr status_pub_;
  rclcpp::TimerBase::SharedPtr timer_;
};

int main(int argc, char * argv[]) {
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
