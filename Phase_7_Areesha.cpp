#include "../include/fault_manager.h"
#include <algorithm> 

// ==========================================
// PHASE 7: FAILOVER & RECOVERY IMPLEMENTATION
// ==========================================
FaultManager::FaultManager(uint32_t self_id)
    : self_id_(self_id) {}

void FaultManager::handle_peer_failure(
    uint32_t failed_peer_id,
    const std::unordered_set<uint32_t>& currently_active_peer_ids,
    FileManager& file_mgr,
    ChatManager& chat_mgr,
    DownloadManager& download_mgr
) {
    if (failed_peer_id == 0 || failed_peer_id == self_id_) {
        return;
    }

    failed_peers_.insert(failed_peer_id);

    // Clean up chat retries aimed at the failed peer
    chat_mgr.drop_pending_for_peer(failed_peer_id);

    // Re-enable chunks that were in-flight on the failed peer
    download_mgr.handle_timeouts_and_peer_loss(currently_active_peer_ids);

    // Remove failed_peer_id from chunk replica ownership lists
    auto& chunks_ref = const_cast<std::unordered_map<uint64_t, ChunkMeta>&>(file_mgr.get_chunks());
    for (auto& kv : chunks_ref) {
        auto& replicas = kv.second.replica_peer_ids;
        replicas.erase(
            std::remove(replicas.begin(), replicas.end(), failed_peer_id),
            replicas.end()
        );
    }
}

std::vector<uint32_t> FaultManager::get_backup_sources(
    uint32_t file_id,
    uint32_t chunk_index,
    const FileManager& file_mgr,
    const std::unordered_set<uint32_t>& active_peer_ids
) const {
    std::vector<uint32_t> sources;
    uint64_t ckey = FileManager::make_chunk_key(file_id, chunk_index);
    const auto& chunks = file_mgr.get_chunks();
    auto it = chunks.find(ckey);
    if (it == chunks.end()) {
        return sources;
    }

    for (uint32_t pid : it->second.replica_peer_ids) {
        if (pid == self_id_ || active_peer_ids.find(pid) != active_peer_ids.end()) {
            sources.push_back(pid);
        }
    }

    return sources;
}

std::vector<ReplicationTask> FaultManager::plan_re_replication(
    FileManager& file_mgr,
    const std::vector<uint32_t>& active_peer_ids,
    size_t min_replicas
) {
    std::vector<ReplicationTask> tasks;
    if (active_peer_ids.empty()) {
        return tasks;
    }

    std::unordered_set<uint32_t> active_set(active_peer_ids.begin(), active_peer_ids.end());
    active_set.insert(self_id_);

    auto& chunks_ref = const_cast<std::unordered_map<uint64_t, ChunkMeta>&>(file_mgr.get_chunks());

    for (auto& kv : chunks_ref) {
        ChunkMeta& cmeta = kv.second;

        // Keep only currently active peers (plus self if holding chunk)
        cmeta.replica_peer_ids.erase(
            std::remove_if(
                cmeta.replica_peer_ids.begin(),
                cmeta.replica_peer_ids.end(),
                [&](uint32_t pid) {
                    return active_set.find(pid) == active_set.end();
                }
            ),
            cmeta.replica_peer_ids.end()
        );

        size_t desired = std::min(min_replicas, active_set.size());
        if (cmeta.replica_peer_ids.size() >= desired || cmeta.replica_peer_ids.empty()) {
            continue;
        }

        // Pick a surviving active source peer that has this chunk
        uint32_t surviving_source = 0;
        for (uint32_t pid : cmeta.replica_peer_ids) {
            if (active_set.find(pid) != active_set.end()) {
                surviving_source = pid;
                break;
            }
        }
        if (surviving_source == 0) {
            continue;
        }

        size_t guard = 0;
        while (cmeta.replica_peer_ids.size() < desired && guard < active_peer_ids.size() * 2) {
            uint32_t candidate = active_peer_ids[rr_target_cursor_ % active_peer_ids.size()];
            rr_target_cursor_++;
            guard++;

            if (candidate == surviving_source) {
                continue;
            }
            if (std::find(cmeta.replica_peer_ids.begin(), cmeta.replica_peer_ids.end(), candidate) ==
                cmeta.replica_peer_ids.end()) {
                ReplicationTask t;
                t.file_id = cmeta.file_id;
                t.chunk_index = cmeta.chunk_index;
                t.source_peer_id = surviving_source;
                t.target_peer_id = candidate;
                tasks.push_back(t);

                cmeta.replica_peer_ids.push_back(candidate);
            }
        }
    }

    return tasks;
}

bool FaultManager::is_file_recoverable(
    uint32_t file_id,
    const FileManager& file_mgr,
    const std::unordered_set<uint32_t>& active_peer_ids
) const {
    const auto& files = file_mgr.get_files();
    auto fit = files.find(file_id);
    if (fit == files.end() || fit->second.total_chunks == 0) {
        return false;
    }

    const FileMeta& fm = fit->second;
    for (uint32_t c = 0; c < fm.total_chunks; ++c) {
        std::vector<uint8_t> local_buf;
        if (file_mgr.read_chunk_bytes(file_id, c, local_buf) && !local_buf.empty()) {
            continue;
        }

        auto backups = get_backup_sources(file_id, c, file_mgr, active_peer_ids);
        if (backups.empty()) {
            return false;
        }
    }

    return true;
}

const std::unordered_set<uint32_t>& FaultManager::get_failed_peers() const {
    return failed_peers_;
}
