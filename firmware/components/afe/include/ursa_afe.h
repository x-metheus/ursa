/* 板级 AEC：把 ESP-SR 的 AFE 包一层，交给 Rust 侧调用。
 *
 * 采集回来的四路按官方板级约定排成 R/M/N/M（第 0 路是喇叭回采的参考信号，
 * 第 1、3 路是麦克风），AFE 打开 aec_init，fetch 出来的是消掉回声之后的单路。 */
#pragma once

#include <stdint.h>

#include "esp_err.h"

#ifdef __cplusplus
extern "C" {
#endif

/* 建 AFE。sample_rate 只支持 16000。 */
esp_err_t ursa_afe_start(int sample_rate);

/* 喂一次要交进去的每路样本数。 */
int ursa_afe_feed_samples(void);

/* 喂给 AFE 的通道数。 */
int ursa_afe_channels(void);

/* fetch 一次交出来的单路样本数（每声道）。 */
int ursa_afe_fetch_samples(void);

/* 交进一帧交织的多路样本，长度是 ursa_afe_feed_samples() × ursa_afe_channels()。 */
esp_err_t ursa_afe_feed(const int16_t *samples);

/* 按已喂进去还没取出来的量，取出消掉回声之后的单路样本。
   返回写进 out 的样本数，0 表示暂时没有。 */
int ursa_afe_fetch(int16_t *out, int out_samples);

/* 这一帧 VAD 判成有声。 */
int ursa_afe_speaking(void);

#ifdef __cplusplus
}
#endif
