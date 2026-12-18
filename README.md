# Multithreaded Cricket Simulator

A command-line T20 match doubles as an operating systems scheduling demonstration. Batter, bowler and fielder threads coordinate each delivery using POSIX threads, condition variables and semaphores. Each run simulates the toss and two innings, then prints the scorecards, a ball-by-ball Gantt chart and the match result.

## Build and run

Use GCC with POSIX thread support on Linux or MinGW-w64 on Windows. From the repository root:

```sh
g++ -std=c++17 -O2 -pthread src/main.cpp -o cricket-simulator
./cricket-simulator
```

In Windows PowerShell, run `.\cricket-simulator.exe`. To build with CMake, use `cmake -S . -B build` and `cmake --build build`. On Windows, select the MinGW Makefiles generator.

## Project materials

- [Simulation source](src/main.cpp)
- [Sample match and Gantt chart](examples/sample-run.txt)
- [Project report](docs/project-report.pdf)
- [Demo recording](https://github.com/Sohan023/multithreaded-cricket-simulator/releases/tag/project-demo)
