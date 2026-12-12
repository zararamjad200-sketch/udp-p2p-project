#ifndef FAULT_MANAGER_H
#define FAULT_MANAGER_H

#include <cstdint>
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include "file_manager.h"
#include "chat_manager.h"
#include "download_manager.h"

// PHASE 7

struct ReplicationTask {
    uint32_t file_id = 0;
    uint32_t chunk_index = 0;
    uint32_t source_peer_id = 0; // Active peer that currently holds the chunk
    uint32_t target_peer_id = 0; // Active peer that should receive a replica
};

class FaultManager {
public:
    explicit FaultManager(uint32_t self_id);

    // Handles peer failure/departure: prunes dead peer from chunk replicas,
    // drops pending chat ACKs to that peer, and releases in-flight downloads
    void handle_peer_failure(
        uint32_t failed_peer_id,
        const std::unordered_set<uint32_t>& currently_active_peer_ids,
        FileManager& file_mgr,
        ChatManager& chat_mgr,
        DownloadManager& download_mgr
    );

    // Returns active backup peer IDs that still hold a given chunk
    std::vector<uint32_t> get_backup_sources(
        uint32_t file_id,
        uint32_t chunk_index,
        const FileManager& file_mgr,
        const std::unordered_set<uint32_t>& active_peer_ids
    ) const;

    // Plans replication tasks for chunks whose active replica count is below min_replicas
    std::vector<ReplicationTask> plan_re_replication(
        FileManager& file_mgr,
        const std::vector<uint32_t>& active_peer_ids,
        size_t min_replicas = MIN_REPLICAS_PER_CHUNK
    );

    // Returns true if at least one active peer (or self) holds every chunk of the file
    bool is_file_recoverable(
        uint32_t file_id,
        const FileManager& file_mgr,
        const std::unordered_set<uint32_t>& active_peer_ids
    ) const;

    const std::unordered_set<uint32_t>& get_failed_peers() const;

private:
    uint32_t self_id_;
    std::unordered_set<uint32_t> failed_peers_;
    size_t rr_target_cursor_ = 0;
};

#endif // FAULT_MANAGER_H
