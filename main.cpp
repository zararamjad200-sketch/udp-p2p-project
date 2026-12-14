#include "../include/socket_utils.h"
#include "../include/p2p_engine.h"
#include <iostream>
#include <cstdlib>
#include <string>

int main(int argc, char* argv[]) {
    EngineConfig cfg;
    bool has_flags = false;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--id" && i + 1 < argc) {
            cfg.self_id = static_cast<uint32_t>(std::stoul(argv[++i]));
            has_flags = true;
        } else if (arg == "--port" && i + 1 < argc) {
            cfg.port = static_cast<uint16_t>(std::stoi(argv[++i]));
            has_flags = true;
        } else if (arg == "--dir" && i + 1 < argc) {
            cfg.data_dir = argv[++i];
            has_flags = true;
        } else if (arg == "--peer-ip" && i + 1 < argc) {
            cfg.bootstrap_ip = argv[++i];
            has_flags = true;
        } else if (arg == "--peer-port" && i + 1 < argc) {
            cfg.bootstrap_port = static_cast<uint16_t>(std::stoi(argv[++i]));
            has_flags = true;
        }
    }

    if (!has_flags) {
        if (argc >= 2) cfg.self_id = static_cast<uint32_t>(std::stoul(argv[1]));
        if (argc >= 3) cfg.port = static_cast<uint16_t>(std::stoi(argv[2]));
        if (argc >= 4) cfg.data_dir = argv[3];
        if (argc >= 5) cfg.bootstrap_ip = argv[4];
        if (argc >= 6) cfg.bootstrap_port = static_cast<uint16_t>(std::stoi(argv[5]));
    }

    int sockfd = create_and_bind_udp_socket(cfg.port);
    if (sockfd < 0) {
        std::cerr << "[ERROR] Failed to bind UDP socket on port " << cfg.port << "\n";
        return 1;
    }
    set_non_blocking(sockfd);

    PeerManager peer_mgr(cfg.self_id, 6);
    ChatManager chat_mgr(cfg.self_id, 500, 5);
    FileManager file_mgr(cfg.self_id, cfg.data_dir, DEFAULT_CHUNK_SIZE);
    DownloadManager download_mgr(cfg.self_id, cfg.data_dir, 1200, 5);
    FaultManager fault_mgr(cfg.self_id);

    P2PEngine engine(cfg, sockfd, peer_mgr, chat_mgr, file_mgr, download_mgr, fault_mgr);
    engine.run();

    close(sockfd);
    return 0;
}
