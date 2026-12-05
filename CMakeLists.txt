cmake_minimum_required(VERSION 3.16)

project(epoll_server LANGUAGES CXX)

add_library(server STATIC
    src/epoll_server.cpp
    src/Message.cpp
    src/TaskQueue.cpp
    src/ThreadPool.cpp
)

target_include_directories(server PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_features(server PUBLIC
    cxx_std_17
)

add_executable(epoll_server
    src/main.cpp
)

target_link_libraries(epoll_server PRIVATE
    server
)