#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <cstdint>
#include <string>
#include <vector>
#include <cstring>
#include <arpa/inet.h>

constexpr uint8_t PROTOCOL_VERSION = 1;

enum class MessageType : uint8_t {
    JOIN = 1,
    LEAVE = 2,
    HEARTBEAT = 3,
    CHAT = 4,
    ACK = 5,
    CHUNK_REQUEST = 6,
    CHUNK_DATA = 7
};

#pragma pack(push, 1)
struct PacketHeader {
    uint8_t  version;
    uint8_t  msg_type;
    uint16_t checksum;     // Simple 16-bit header/packet checksum (network byte order)
    uint32_t sender_id;    // Network byte order
    uint32_t seq_num;      // Network byte order
    uint32_t payload_len;  // Network byte order
};
#pragma pack(pop)

constexpr size_t PACKET_HEADER_SIZE = sizeof(PacketHeader); // 16 bytes

std::vector<uint8_t> serialize_binary_packet(
    MessageType type,
    uint32_t sender_id,
    uint32_t seq_num,
    const uint8_t* payload_data,
    uint32_t payload_len
);

std::vector<uint8_t> serialize_packet(
    MessageType type,
    uint32_t sender_id,
    uint32_t seq_num,
    const std::string& payload
);

bool deserialize_header(
    const uint8_t* buffer,
    size_t buffer_size,
    PacketHeader& out_host_header
);

#endif // PROTOCOL_H
