#include <iostream>
#include <sstream>
#include "kvstore/storage_engine.hpp"

// Minimal interactive/scriptable CLI for manual testing:
//   put <key> <value>
//   get <key>
//   del <key>
//   stats
//   compact
//   quit

int main(int argc, char** argv) {
    std::string path = argc > 1 ? argv[1] : "kvstore.log";
    kvstore::StorageEngine engine(path);

    std::cout << "kvstore CLI -- log file: " << path << "\n";
    std::string line;
    while (std::getline(std::cin, line)) {
        std::istringstream iss(line);
        std::string cmd;
        iss >> cmd;
        if (cmd == "put") {
            std::string key, value;
            iss >> key;
            std::getline(iss, value);
            if (!value.empty() && value[0] == ' ') value.erase(0, 1);
            engine.put(key, value);
            std::cout << "OK\n";
        } else if (cmd == "get") {
            std::string key;
            iss >> key;
            auto v = engine.get(key);
            std::cout << (v ? *v : "(nil)") << "\n";
        } else if (cmd == "del") {
            std::string key;
            iss >> key;
            engine.remove(key);
            std::cout << "OK\n";
        } else if (cmd == "compact") {
            engine.compact();
            std::cout << "OK\n";
        } else if (cmd == "stats") {
            auto s = engine.stats();
            std::cout << "puts=" << s.puts << " gets=" << s.gets << " deletes=" << s.deletes
                       << " cache_hits=" << s.cache_hits << " cache_misses=" << s.cache_misses
                       << " keys_live=" << s.keys_live << " log_size_bytes=" << s.log_size_bytes
                       << "\n";
        } else if (cmd == "quit" || cmd == "exit") {
            break;
        } else if (!cmd.empty()) {
            std::cout << "unknown command: " << cmd << "\n";
        }
    }
    return 0;
}
