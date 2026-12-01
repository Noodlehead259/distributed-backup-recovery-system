#include <iostream>
#include <string>
#include <vector>

#include "client/client.h"
#include "common/config.h"

namespace {

void PrintUsage(const char* prog) {
    std::cerr << "Usage: " << prog << " [--coordinator <host:port>] <command> [args...]\n"
              << "Commands:\n"
              << "  backup <local_file> <logical_name>   Back up a local file\n"
              << "  restore <logical_name> <dest_file>   Restore a logical file\n"
              << "  list                                 List backed-up logical files\n"
              << "  info <logical_name>                  Show manifest and replica info\n"
              << "  status                               Show cluster node health & chunk counts\n"
              << "  repair                               Trigger an immediate repair scan\n";
}

}  // namespace

int main(int argc, char** argv) {
    auto cfg_or = dbrs::LoadClientConfigFromEnv();
    if (!cfg_or.ok()) {
        std::cerr << "Configuration error: " << cfg_or.status().ToString() << "\n";
        return 1;
    }
    dbrs::ClientConfig cfg = cfg_or.value();

    std::vector<std::string> args;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--coordinator") {
            if (i + 1 >= argc) {
                std::cerr << "--coordinator requires an argument\n";
                return 1;
            }
            cfg.coordinator_address = argv[++i];
        } else if (a == "--help" || a == "-h") {
            PrintUsage(argv[0]);
            return 0;
        } else {
            args.push_back(std::move(a));
        }
    }

    if (args.empty()) {
        PrintUsage(argv[0]);
        return 1;
    }

    dbrs::BackupClient client(cfg);
    const std::string& cmd = args[0];

    if (cmd == "backup") {
        if (args.size() != 3) {
            std::cerr << "Usage: backup <local_file> <logical_name>\n";
            return 1;
        }
        auto res = client.BackupFile(args[1], args[2]);
        if (!res.ok()) {
            std::cerr << "Backup failed: " << res.status().ToString() << "\n";
            return 1;
        }
        const auto& s = res.value();
        std::cout << "Backed up '" << s.logical_name << "' (" << s.original_size
                  << " bytes, chunks=" << s.total_chunks
                  << ", uploaded=" << s.uploaded_chunks
                  << ", deduplicated=" << s.deduplicated_chunks << ")\n";
        return 0;
    }

    if (cmd == "restore") {
        if (args.size() != 3) {
            std::cerr << "Usage: restore <logical_name> <dest_file>\n";
            return 1;
        }
        auto res = client.RestoreFile(args[1], args[2]);
        if (!res.ok()) {
            std::cerr << "Restore failed: " << res.status().ToString() << "\n";
            return 1;
        }
        const auto& s = res.value();
        std::cout << "Restored '" << s.logical_name << "' to '" << args[2] << "' ("
                  << s.restored_size << " bytes, chunks=" << s.total_chunks << ")\n";
        return 0;
    }

    if (cmd == "list") {
        if (args.size() != 1) {
            std::cerr << "Usage: list\n";
            return 1;
        }
        auto res = client.ListFiles();
        if (!res.ok()) {
            std::cerr << "List failed: " << res.status().ToString() << "\n";
            return 1;
        }
        if (res.value().empty()) {
            std::cout << "No backed-up files found.\n";
            return 0;
        }
        for (const auto& f : res.value()) {
            std::cout << f.logical_name << "\tsize=" << f.original_size
                      << "\tchunks=" << f.chunk_count << "\n";
        }
        return 0;
    }

    if (cmd == "info") {
        if (args.size() != 2) {
            std::cerr << "Usage: info <logical_name>\n";
            return 1;
        }
        auto res = client.GetFileInfo(args[1]);
        if (!res.ok()) {
            std::cerr << "Info failed: " << res.status().ToString() << "\n";
            return 1;
        }
        const auto& m = res.value();
        std::cout << "File: " << m.logical_name << "\n"
                  << "Size: " << m.original_size << " bytes\n"
                  << "Chunks: " << m.chunks.size() << "\n";
        for (size_t i = 0; i < m.chunks.size(); ++i) {
            const auto& c = m.chunks[i];
            std::cout << "  [" << i << "] hash=" << c.chunk_hash
                      << " size=" << c.chunk_size
                      << " offset=" << c.offset
                      << " active_replicas=[";
            for (size_t j = 0; j < c.active_replica_nodes.size(); ++j) {
                if (j > 0) std::cout << ",";
                std::cout << c.active_replica_nodes[j];
            }
            std::cout << "]";
            if (!c.unavailable_replica_nodes.empty()) {
                std::cout << " unavailable=[";
                for (size_t j = 0; j < c.unavailable_replica_nodes.size(); ++j) {
                    if (j > 0) std::cout << ",";
                    std::cout << c.unavailable_replica_nodes[j];
                }
                std::cout << "]";
            }
            std::cout << "\n";
        }
        return 0;
    }

    if (cmd == "status") {
        if (args.size() != 1) {
            std::cerr << "Usage: status\n";
            return 1;
        }
        auto res = client.GetClusterStatus();
        if (!res.ok()) {
            std::cerr << "Status failed: " << res.status().ToString() << "\n";
            return 1;
        }
        const auto& st = res.value();
        std::cout << "Replication factor: " << st.replication_factor << "\n"
                  << "Total files: " << st.total_files << "\n"
                  << "Total unique chunks: " << st.total_unique_chunks << "\n"
                  << "Under-replicated chunks: " << st.under_replicated_chunks << "\n"
                  << "Unavailable chunks: " << st.unavailable_chunks << "\n"
                  << "Storage nodes:\n";
        for (const auto& n : st.nodes) {
            std::cout << "  " << n.node_id << " (" << n.address << "): "
                      << (n.healthy ? "HEALTHY" : "UNHEALTHY")
                      << " (failures=" << n.consecutive_failures << ")";
            if (!n.last_error.empty()) {
                std::cout << " last_error=" << n.last_error;
            }
            std::cout << "\n";
        }
        return 0;
    }

    if (cmd == "repair") {
        if (args.size() != 1) {
            std::cerr << "Usage: repair\n";
            return 1;
        }
        auto res = client.TriggerRepair();
        if (!res.ok()) {
            std::cerr << "Repair failed: " << res.status().ToString() << "\n";
            return 1;
        }
        const auto& r = res.value();
        std::cout << "Repair scan complete: scanned=" << r.scanned_chunks
                  << " repaired=" << r.repaired_chunks
                  << " still_under_replicated=" << r.still_under_replicated
                  << " unrecoverable=" << r.unrecoverable_chunks << "\n";
        return 0;
    }

    std::cerr << "Unknown command: " << cmd << "\n";
    PrintUsage(argv[0]);
    return 1;
}
