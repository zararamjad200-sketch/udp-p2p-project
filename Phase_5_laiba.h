#ifndef FILE_MANAGER_H
#define FILE_MANAGER_H

#include <cstdint>
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>

constexpr uint32_t DEFAULT_CHUNK_SIZE = 8192; // 8 KB chunks
constexpr size_t MIN_REPLICAS_PER_CHUNK = 2;

struct ChunkMeta {
    std::string file_name;
    uint32_t file_id = 0;
    uint32_t chunk_index = 0;
    uint32_t total_chunks = 0;
    uint32_t chunk_size = 0;
    uint32_t checksum = 0;
    std::vector<uint32_t> replica_peer_ids;
};

struct FileMeta {
    std::string file_name;
    uint32_t file_id = 0;
    uint64_t file_size = 0;
    uint32_t chunk_size = DEFAULT_CHUNK_SIZE;
    uint32_t total_chunks = 0;
    std::vector<uint32_t> chunk_checksums;
};

class FileManager {
public:
    explicit FileManager(
        uint32_t self_id,
        const std::string& data_dir,
        uint32_t chunk_size = DEFAULT_CHUNK_SIZE
    );

    bool scan_local_directory();
    bool read_chunk_bytes(uint32_t file_id, uint32_t chunk_index, std::vector<uint8_t>& out_bytes) const;
    bool store_received_chunk(uint32_t file_id, uint32_t chunk_index, uint32_t from_peer_id, const std::vector<uint8_t>& data);

    void prune_peer_from_replicas(uint32_t peer_id);
    void retain_only_active_replicas(const std::unordered_set<uint32_t>& active_set);

    void merge_remote_metadata(
        uint32_t owner_peer_id,
        const FileMeta& file_meta,
        const std::vector<uint32_t>& available_chunk_indices
    );

    std::string export_metadata_payload() const;
    void import_metadata_payload(uint32_t from_peer_id, const std::string& payload);

    const std::unordered_map<uint32_t, FileMeta>& get_files() const { return files_; }
    const std::unordered_map<uint64_t, ChunkMeta>& get_chunks() const { return chunks_; }

    static uint64_t make_chunk_key(uint32_t file_id, uint32_t chunk_index);
    static uint32_t compute_simple_checksum(const uint8_t* data, size_t len);

private:
    uint32_t self_id_;
    std::string data_dir_;
    uint32_t chunk_size_;

    std::unordered_map<uint32_t, FileMeta> files_;
    std::unordered_map<uint64_t, ChunkMeta> chunks_;
    std::unordered_map<uint64_t, std::vector<uint8_t>> local_chunk_cache_;

    static uint32_t generate_file_id(const std::string& filename);
    std::string chunk_storage_path(uint32_t file_id, uint32_t chunk_index) const;
};

#endif // FILE_MANAGER_H




