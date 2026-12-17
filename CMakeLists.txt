cmake_minimum_required(VERSION 3.8)
project(robostate_monitor)

if(CMAKE_COMPILER_IS_GNUCXX OR CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  add_compile_options(-Wall -Wextra -Wpedantic)
endif()

find_package(ament_cmake REQUIRED)
find_package(rclcpp REQUIRED)
find_package(sensor_msgs REQUIRED)
find_package(std_msgs REQUIRED)
find_package(ament_index_cpp REQUIRED)
find_package(nlohmann_json REQUIRED)

add_executable(monitor_node src/monitor_node.cpp)
ament_target_dependencies(monitor_node
  rclcpp
  sensor_msgs
  std_msgs
  ament_index_cpp
)
target_link_libraries(monitor_node nlohmann_json::nlohmann_json)

install(TARGETS monitor_node
  DESTINATION lib/${PROJECT_NAME}
)

install(DIRECTORY config
  DESTINATION share/${PROJECT_NAME}
)

ament_package()
