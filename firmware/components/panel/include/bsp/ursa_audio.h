#pragma once

#include <stdint.h>

/* 收发共用 4 个 DMA 描述符。16 kHz 下每个描述符 10 ms，整环 40 ms。 */
#define URSA_AUDIO_DMA_DESCRIPTORS 4
#define URSA_AUDIO_DMA_FRAMES 160
#define URSA_AUDIO_DMA_SLOTS 2
#define URSA_AUDIO_DMA_SLOT_BYTES 4
#define URSA_AUDIO_DMA_FRAME_BYTES (URSA_AUDIO_DMA_SLOTS * URSA_AUDIO_DMA_SLOT_BYTES)
#define URSA_AUDIO_DMA_DESCRIPTOR_BYTES (URSA_AUDIO_DMA_FRAMES * URSA_AUDIO_DMA_FRAME_BYTES)

typedef struct {
    uint64_t start;
    uint64_t end;
} ursa_audio_range_t;
