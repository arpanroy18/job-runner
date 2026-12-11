CXX ?= g++
CXXFLAGS ?= -O2 -Wall -Wextra -Wpedantic -std=c++20 -Isrc
LDFLAGS ?= -pthread

CORE_SRC := $(filter-out src/main.cpp, $(wildcard src/*.cpp src/*/*.cpp))
CORE_OBJ := $(CORE_SRC:src/%.cpp=build/%.o)
MAIN_OBJ := build/main.o

jr: $(CORE_OBJ) $(MAIN_OBJ)
	$(CXX) $(CORE_OBJ) $(MAIN_OBJ) -o $@ $(LDFLAGS)


build/%.o: src/%.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -c $< -o $@

clean:
	rm -rf build jr

.PHONY: clean
