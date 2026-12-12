cmake_minimum_required(VERSION 3.16)
project(jr CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra -Wpedantic)

add_library(jr_core STATIC
  src/common/net.cpp
  src/common/proto.cpp
  src/common/tailscale.cpp
  src/common/util.cpp
  src/sched/journal.cpp
  src/sched/prequal.cpp
  src/sched/scheduler.cpp
  src/worker/worker.cpp
  src/cli/cli.cpp
)
target_include_directories(jr_core PUBLIC src)
target_link_libraries(jr_core PUBLIC pthread)

add_executable(jr src/main.cpp)
target_link_libraries(jr PRIVATE jr_core)

enable_testing()
add_executable(test_prequal tests/test_prequal.cpp)
target_link_libraries(test_prequal PRIVATE jr_core)
add_test(NAME test_prequal COMMAND test_prequal)
