CXX ?= g++
CXXFLAGS ?= -O2 -Wall -Wextra -Wpedantic -std=c++20 -Isrc
LDFLAGS ?= -pthread

CORE_SRC := $(filter-out src/main.cpp, $(wildcard src/*.cpp src/*/*.cpp))
CORE_OBJ := $(CORE_SRC:src/%.cpp=build/%.o)
MAIN_OBJ := build/main.o
TEST_OBJ := build/tests/test_prequal.o

probeq: $(CORE_OBJ) $(MAIN_OBJ)
	$(CXX) $(CORE_OBJ) $(MAIN_OBJ) -o $@ $(LDFLAGS)

test_prequal: $(CORE_OBJ) $(TEST_OBJ)
	$(CXX) $(CORE_OBJ) $(TEST_OBJ) -o $@ $(LDFLAGS)

test: test_prequal
	./test_prequal

build/%.o: src/%.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -c $< -o $@

build/tests/%.o: tests/%.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -c $< -o $@

clean:
	rm -rf build probeq test_prequal

.PHONY: clean test
