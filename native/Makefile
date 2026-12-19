# Builds the C++ pthread download engine.
#   make            -> plain HTTP engine (no extra libraries)
#   make TLS=1      -> HTTP + HTTPS (needs OpenSSL headers: sudo apt install libssl-dev)
#   make clean
CXX      ?= g++
CXXFLAGS ?= -O2 -std=c++11 -Wall -Wextra -pthread
LDLIBS   ?=
ifeq ($(TLS),1)
  CXXFLAGS += -DUSE_OPENSSL
  LDLIBS   += -lssl -lcrypto
endif

all: idm_engine

idm_engine: idm_engine.cpp
	$(CXX) $(CXXFLAGS) -o $@ $< $(LDLIBS)

clean:
	rm -f idm_engine

.PHONY: all clean
