#pragma once

#include <stdint.h>
#ifndef URSA_AUDIO_OUTPUT_SELF_TEST
#include "esp_err.h"
#endif

#ifdef __cplusplus
extern "C" {
#endif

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

/** 单个播放任务等待 DMA 进度或任务通知。事件可以合并，醒来后需复查状态。
 * UINT32_MAX 表示一直等待，0 表示立即检查。返回 ESP_OK、ESP_ERR_TIMEOUT，
 * 或者在通知设施尚未初始化时返回 ESP_ERR_INVALID_STATE。
 */
esp_err_t ursa_audio_wait_event(uint32_t timeout_ms);

/** 在任务上下文通知播放任务重新检查工作，包括新 PCM 或 Spoken segment 结束标记。 */
void ursa_audio_notify_playback(void);

#ifdef __cplusplus
}
#endif
