/* 板级 AEC：ESP-SR 的 AFE 包一层给 Rust 用。
 *
 * 板级包采回四路，第 0 路是功放输出的回采（原理图网络标号 AEC），第 1、3 路是
 * 麦克风，所以按官方板级约定排成 R/M/N/M 交给 AFE，并打开 aec_init。
 * fetch 出来的是消掉回声之后的单路，上行送给服务端的就是这一路。
 */
#include <string.h>

#include "esp_log.h"
#include "esp_heap_caps.h"
#include "freertos/FreeRTOS.h"

#include "esp_afe_config.h"
#include "esp_afe_sr_iface.h"
#include "esp_afe_sr_models.h"

#include "ursa_afe.h"

static const char *TAG = "ursa_afe";

/* 官方板级包给这块 ES7210 的通道语义：R(eference) / M(ic) / N(one) / M(ic)。 */
static const char *URSA_AFE_FORMAT = "RMNM";

static const esp_afe_sr_iface_t *afe_interface;
static esp_afe_sr_data_t *afe_data;
static int afe_speaking;
/* 已经喂进去、还没取出来的样本数（每声道）。 */
static int afe_pending;

/* AFE 的解码缓冲和它自己的任务都是按 PSRAM 给的，
   片内内存早被编解码器、Wi-Fi 和显示 DMA 分完了。 */
esp_err_t ursa_afe_start(int sample_rate)
{
    if (afe_data != NULL) {
        return ESP_OK;
    }
    if (sample_rate != 16000) {
        ESP_LOGE(TAG, "采样率只支持 16000，收到 %d", sample_rate);
        return ESP_ERR_INVALID_ARG;
    }
    /* 这一版不用 WakeNet 和 NS 模型，也就不需要模型分区：
       消回声、双麦和 WebRTC 的 VAD 都是代码里的算法。 */
    afe_config_t *config = afe_config_init(URSA_AFE_FORMAT, NULL, AFE_TYPE_SR, AFE_MODE_LOW_COST);
    if (config == NULL) {
        ESP_LOGE(TAG, "AFE 配置没建起来");
        return ESP_FAIL;
    }
    config->aec_init = true;
    config->aec_mode = AEC_MODE_SR_LOW_COST;
    config->wakenet_init = false;
    config->vad_init = true;
    config->ns_init = false;
    config->agc_init = false;
    config->memory_alloc_mode = AFE_MEMORY_ALLOC_MORE_PSRAM;
    afe_config_print(config);

    afe_interface = esp_afe_handle_from_config(config);
    if (afe_interface == NULL) {
        ESP_LOGE(TAG, "拿不到 AFE 接口");
        afe_config_free(config);
        return ESP_FAIL;
    }
    afe_data = afe_interface->create_from_config(config);
    afe_config_free(config);
    if (afe_data == NULL) {
        ESP_LOGE(TAG, "AFE 没建起来");
        return ESP_FAIL;
    }
    afe_interface->print_pipeline(afe_data);
    ESP_LOGI(TAG, "板级 AEC 已打开 %s 片内剩 %u", URSA_AFE_FORMAT,
             (unsigned) heap_caps_get_free_size(MALLOC_CAP_INTERNAL));
    return ESP_OK;
}

int ursa_afe_feed_samples(void)
{
    return afe_data == NULL ? 0 : afe_interface->get_feed_chunksize(afe_data);
}

int ursa_afe_channels(void)
{
    return afe_data == NULL ? 0 : afe_interface->get_feed_channel_num(afe_data);
}

int ursa_afe_fetch_samples(void)
{
    return afe_data == NULL ? 0 : afe_interface->get_fetch_chunksize(afe_data);
}

esp_err_t ursa_afe_feed(const int16_t *samples)
{
    if (afe_data == NULL || samples == NULL) {
        return ESP_FAIL;
    }
    afe_interface->feed(afe_data, samples);
    afe_pending += afe_interface->get_feed_chunksize(afe_data);
    return ESP_OK;
}

/* AFE 一次取出来的样本数比一次喂进去的少，所以每喂一帧要按欠账取；
   取不够环形缓冲会满（Ringbuffer of AFE(FEED) is full），
   取过头又会空（Ringbuffer of AFE is empty）。 */
int ursa_afe_fetch(int16_t *out, int out_samples)
{
    if (afe_data == NULL || out == NULL) {
        return 0;
    }
    int fetch_size = afe_interface->get_fetch_chunksize(afe_data);
    int written = 0;
    while (afe_pending >= fetch_size && written + fetch_size <= out_samples) {
        afe_fetch_result_t *result = afe_interface->fetch_with_delay(afe_data, pdMS_TO_TICKS(200));
        if (result == NULL || result->ret_value == ESP_FAIL || result->data == NULL) {
            break;
        }
        int samples = result->data_size / (int) sizeof(int16_t);
        if (samples <= 0 || written + samples > out_samples) {
            break;
        }
        memcpy(out + written, result->data, (size_t) samples * sizeof(int16_t));
        written += samples;
        afe_pending -= samples;
        afe_speaking = result->vad_state == VAD_SPEECH;
    }
    if (afe_pending < 0) {
        afe_pending = 0;
    }
    return written;
}

int ursa_afe_speaking(void)
{
    return afe_speaking;
}
