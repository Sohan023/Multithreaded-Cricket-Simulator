cmake_minimum_required(VERSION 3.16)
project(multithreaded_cricket_simulator LANGUAGES CXX)

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

add_executable(cricket-simulator src/main.cpp)
target_compile_features(cricket-simulator PRIVATE cxx_std_17)
target_link_libraries(cricket-simulator PRIVATE Threads::Threads)
