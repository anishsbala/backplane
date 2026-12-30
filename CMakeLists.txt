cmake_minimum_required(VERSION 3.18)
project(backplane LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
add_compile_options(-Wall -Wextra -Wpedantic)

include(CTest)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)

find_path(HIREDIS_INCLUDE_DIR hiredis/hiredis.h)
find_library(HIREDIS_LIBRARY hiredis)

if(NOT HIREDIS_INCLUDE_DIR OR NOT HIREDIS_LIBRARY)
  message(FATAL_ERROR "hiredis was not found. Install libhiredis-dev.")
endif()

set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/proto/backplane.proto)
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

find_program(PROTOC protoc REQUIRED)
find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)

add_custom_command(
  OUTPUT
    ${GENERATED_DIR}/backplane.pb.cc
    ${GENERATED_DIR}/backplane.pb.h
    ${GENERATED_DIR}/backplane.grpc.pb.cc
    ${GENERATED_DIR}/backplane.grpc.pb.h
  COMMAND ${PROTOC}
  ARGS
    --proto_path=${CMAKE_CURRENT_SOURCE_DIR}/proto
    --cpp_out=${GENERATED_DIR}
    --grpc_out=${GENERATED_DIR}
    --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
    ${PROTO_FILE}
  DEPENDS ${PROTO_FILE}
)

add_library(backplane_proto
  ${GENERATED_DIR}/backplane.pb.cc
  ${GENERATED_DIR}/backplane.grpc.pb.cc
)

target_include_directories(backplane_proto PUBLIC ${GENERATED_DIR})
target_link_libraries(backplane_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)

set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS src/transition.lua)
file(READ src/transition.lua LUA_SOURCE)
configure_file(src/transition.h.in generated/transition.h @ONLY)

add_library(backplane_core
  src/redis_store.cpp
  src/task_print.cpp
)

target_include_directories(backplane_core PUBLIC include ${HIREDIS_INCLUDE_DIR})
target_link_libraries(backplane_core PUBLIC ${HIREDIS_LIBRARY} backplane_proto)

add_executable(backplane_server src/server.cpp)
target_link_libraries(backplane_server PRIVATE backplane_core)

add_executable(backplane_worker src/worker.cpp)
target_link_libraries(backplane_worker PRIVATE backplane_core)

add_executable(backplane_client src/client.cpp)
target_link_libraries(backplane_client PRIVATE backplane_core)

if(BUILD_TESTING)
  add_executable(scheduler_policy_test tests/scheduler_policy_test.cpp)
  target_include_directories(scheduler_policy_test PRIVATE include)
  add_test(NAME scheduler_policy_test COMMAND scheduler_policy_test)
  find_package(Python3 3.9 REQUIRED COMPONENTS Interpreter)
  find_program(REDIS_SERVER redis-server REQUIRED)
  find_program(REDIS_CLI redis-cli REQUIRED)
  file(READ tests/scheduler_policy_test.cpp policy)
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS tests/scheduler_policy_test.cpp)
  string(REPLACE "== 95" "== 94" mutant "${policy}")
  file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/mutant.cpp" "${mutant}")
  add_executable(policy_mutant "${CMAKE_CURRENT_BINARY_DIR}/mutant.cpp")
  target_include_directories(policy_mutant PRIVATE include)
  add_executable(legacy_probe tests/legacy.cpp)
  target_link_libraries(legacy_probe PRIVATE backplane_proto)
  add_executable(store_driver tests/store_driver.cpp)
  target_link_libraries(store_driver PRIVATE backplane_core)
  add_test(NAME model COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/tests/model.py)
  add_test(NAME redis_integration COMMAND ${Python3_EXECUTABLE} -B
    ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration.py $<TARGET_FILE:store_driver>)
  add_test(NAME redis_faults COMMAND ${Python3_EXECUTABLE} -B
    ${CMAKE_CURRENT_SOURCE_DIR}/tests/faults.py $<TARGET_FILE:store_driver>)
  foreach(suite IN ITEMS fencing workers)
    add_test(NAME ${suite} COMMAND ${Python3_EXECUTABLE} -B
      ${CMAKE_CURRENT_SOURCE_DIR}/tests/${suite}.py $<TARGET_FILE:store_driver>)
  endforeach()
  set_tests_properties(redis_faults fencing workers PROPERTIES TIMEOUT 90)
  set_tests_properties(scheduler_policy_test model redis_integration PROPERTIES TIMEOUT 30)
endif()
