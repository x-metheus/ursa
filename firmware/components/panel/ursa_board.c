#ifdef URSA_AUDIO_OUTPUT_SELF_TEST
#include <assert.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

typedef int esp_err_t;
#include "include/bsp/ursa_audio.h"

typedef unsigned TickType_t;
typedef int BaseType_t;
typedef bool StaticSemaphore_t;
typedef StaticSemaphore_t *SemaphoreHandle_t;
typedef int portMUX_TYPE;
typedef void *i2s_chan_handle_t;
typedef struct { void *dma_buf; size_t size; } i2s_event_data_t;
#define ESP_OK 0
#define ESP_FAIL -1
#define ESP_ERR_INVALID_ARG 1
#define ESP_ERR_INVALID_STATE 2
#define ESP_ERR_TIMEOUT 3
#define IRAM_ATTR
#define DRAM_ATTR
#define portMUX_INITIALIZER_UNLOCKED 0
#define portENTER_CRITICAL(lock) ((void) (lock))
#define portEXIT_CRITICAL(lock) ((void) (lock))
#define portENTER_CRITICAL_ISR(lock) ((void) (lock))
#define portEXIT_CRITICAL_ISR(lock) ((void) (lock))
#define configTICK_RATE_HZ 1000
#define pdMS_TO_TICKS(ms) (ms)
#define pdTRUE 1
#define pdFALSE 0
#define portMAX_DELAY UINT32_MAX
#define portYIELD_FROM_ISR(woken) ((void) (woken))
static bool test_speaker_enabled;
static TickType_t test_ticks;
static TickType_t xTaskGetTickCount(void) { return test_ticks; }
static void (*test_wait_hook)(void);
static SemaphoreHandle_t xSemaphoreCreateBinaryStatic(StaticSemaphore_t *storage)
{
    *storage = false;
    return storage;
}
static BaseType_t xSemaphoreGive(SemaphoreHandle_t sem)
{
    bool already_pending = *sem;
    *sem = true;
    return already_pending ? pdFALSE : pdTRUE;
}
static BaseType_t xSemaphoreGiveFromISR(SemaphoreHandle_t sem, BaseType_t *woken)
{
    BaseType_t given = xSemaphoreGive(sem);
    *woken = given;
    return given;
}
static BaseType_t xSemaphoreTake(SemaphoreHandle_t sem, TickType_t ticks)
{
    if (!*sem && ticks != 0 && test_wait_hook) {
        void (*hook)(void) = test_wait_hook;
        test_wait_hook = NULL;
        hook();
    }
    if (*sem) {
        *sem = false;
        return pdTRUE;
    }
    test_ticks += ticks;
    return pdFALSE;
}
#else
#include "esp_codec_dev.h"
#include "esp_codec_dev_defaults.h"
#include "es7210_adc.h"
#include "esp_err.h"
#include "esp_log.h"
#include "esp_lcd_panel_ops.h"
#include "esp_lcd_panel_io.h"
#include "esp_lcd_touch.h"
#include "esp_attr.h"
#include "esp_rom_sys.h"
#include "driver/gpio.h"
#include "driver/i2c_master.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"

#include "bsp/display.h"
#include "bsp/esp-bsp.h"
#include "bsp/touch.h"
#endif

#ifndef URSA_AUDIO_OUTPUT_SELF_TEST

static const char *TAG = "ursa";
static esp_codec_dev_handle_t ursa_speaker;
static esp_codec_dev_handle_t ursa_mic;
static esp_lcd_panel_io_handle_t ursa_display_io;

/* CST816S 自己开一个 I2C 设备句柄，读的时候用有限超时。
   面板驱动的 esp_lcd_panel_io 固定传 -1（等到底），总线一忙主线程就卡住，
   喂不了狗会触发 task_wdt。这里超时就直接跳过这一帧。 */
#define URSA_TOUCH_ADDR      (0x15)
#define URSA_TOUCH_DATA_REG  (0x02)
#define URSA_TOUCH_SLEEP_REG (0xFE)
#define URSA_TOUCH_CLK_HZ    (100000)
#define URSA_TOUCH_TIMEOUT_MS (20)
static i2c_master_dev_handle_t ursa_touch_dev;
static bool ursa_touch_was_ok = true;

/* BQ27220 与触摸和音频共用板载 I2C 主总线。 */
esp_err_t ursa_battery_read(uint16_t *percent, int16_t *current_ma, uint16_t *voltage_mv)
{
    static i2c_master_dev_handle_t battery;
    if (battery == NULL) {
        i2c_master_bus_handle_t bus = bsp_i2c_get_handle();
        if (bus == NULL) {
            return ESP_ERR_INVALID_STATE;
        }
        i2c_device_config_t cfg = {
            .dev_addr_length = I2C_ADDR_BIT_LEN_7,
            .device_address = 0x55,
            .scl_speed_hz = 100000,
            .scl_wait_us = 20000,
        };
        esp_err_t err = i2c_master_bus_add_device(bus, &cfg, &battery);
        if (err != ESP_OK) {
            return err;
        }
    }

    uint8_t reg = 0x08; /* Voltage, BatteryStatus, Current，均为低字节在前。 */
    uint8_t data[6];
    esp_err_t err = i2c_master_transmit_receive(battery, &reg, 1, data, sizeof(data), 20);
    if (err != ESP_OK) {
        return err;
    }
    if ((data[2] & (1 << 3)) == 0) { /* BATTPRES */
        return ESP_ERR_NOT_FOUND;
    }
    esp_rom_delay_us(100); /* TI 要求两次访问之间至少空闲 66 us。 */
    reg = 0x2C; /* StateOfCharge */
    uint8_t soc[2];
    err = i2c_master_transmit_receive(battery, &reg, 1, soc, sizeof(soc), 20);
    if (err != ESP_OK) {
        return err;
    }
    uint16_t value = (uint16_t) soc[0] | ((uint16_t) soc[1] << 8);
    if (value > 100) {
        return ESP_ERR_INVALID_RESPONSE;
    }
    *percent = value;
    *current_ma = (int16_t) ((uint16_t) data[4] | ((uint16_t) data[5] << 8));
    *voltage_mv = (uint16_t) data[0] | ((uint16_t) data[1] << 8);
    return ESP_OK;
}

esp_lcd_panel_handle_t ursa_display_new(int brightness_percent)
{
    bsp_display_config_t cfg = {
        .max_transfer_sz = BSP_LCD_H_RES * BSP_LCD_V_RES * (BSP_LCD_BITS_PER_PIXEL / 8),
    };
    esp_lcd_panel_handle_t panel = NULL;
    esp_lcd_panel_io_handle_t io = NULL;
    if (bsp_display_new(&cfg, &panel, &io) != ESP_OK) {
        return NULL;
    }
    ursa_display_io = io;
    bsp_display_brightness_init();
    bsp_display_brightness_set(brightness_percent);
    return panel;
}

esp_err_t ursa_display_wait_idle(void)
{
    if (ursa_display_io == NULL) {
        return ESP_ERR_INVALID_STATE;
    }
    /* SPI tx_param drains every queued color chunk before this no-command call returns. */
    return esp_lcd_panel_io_tx_param(ursa_display_io, -1, NULL, 0);
}

esp_lcd_touch_handle_t ursa_touch_new(void)
{
    bsp_display_cfg_t cfg = {0};
    esp_lcd_touch_handle_t touch = NULL;
    if (bsp_touch_new(&cfg, &touch) != ESP_OK) {
        return NULL;
    }
    /* 触摸芯片已在同一根总线上，这里再挂一个自己的设备句柄，
       只是为了后面读坐标时能用短超时。 */
    i2c_device_config_t dev_cfg = {
        .dev_addr_length = I2C_ADDR_BIT_LEN_7,
        .device_address = URSA_TOUCH_ADDR,
        .scl_speed_hz = URSA_TOUCH_CLK_HZ,
        .scl_wait_us = 20000,
    };
    if (i2c_master_bus_add_device(bsp_i2c_get_handle(), &dev_cfg, &ursa_touch_dev) != ESP_OK) {
        ursa_touch_dev = NULL;
        ESP_LOGE(TAG, "触摸设备没有挂上");
    } else {
        /* CST816S 空闲一会儿就自己进休眠，休眠期间不应答 I2C。
           写 DisAutoSleep=1 让它一直应答，否则没过一段时间就读不到。 */
        uint8_t wake[2] = {URSA_TOUCH_SLEEP_REG, 0x01};
        if (i2c_master_transmit(ursa_touch_dev, wake, sizeof(wake), URSA_TOUCH_TIMEOUT_MS) != ESP_OK) {
            ESP_LOGW(TAG, "触摸关休眠失败");
        }
    }
    return touch;
}

bool ursa_touch_read(esp_lcd_touch_handle_t touch, uint16_t *x, uint16_t *y)
{
    uint8_t data[5] = {0};
    uint8_t reg = URSA_TOUCH_DATA_REG;
    uint8_t points;
    esp_err_t err = ESP_FAIL;
    int attempt;

    (void) touch;
    if (ursa_touch_dev == NULL) {
        return false;
    }
    /* CST816S 在两次读之间要一点空闲；连续读会有一半的事务拿不到应答。
       读失败就隔 2 ms 重试，不去动总线，避免把编解码器的事务也打断。 */
    for (attempt = 0; attempt < 3; attempt++) {
        err = i2c_master_transmit_receive(ursa_touch_dev, &reg, 1, data, sizeof(data),
                                          URSA_TOUCH_TIMEOUT_MS);
        if (err == ESP_OK) {
            break;
        }
        vTaskDelay(pdMS_TO_TICKS(2));
    }
    if (err != ESP_OK) {
        if (ursa_touch_was_ok) {
            ESP_LOGW(TAG, "触摸读取失败 %d", (int) err);
            ursa_touch_was_ok = false;
        }
        /* 只跳过这一帧。这条总线上还挂着 ES8311 和 ES7210，
           不能在这里复位整条总线，否则会打断编解码器正在做的事务。 */
        return false;
    }
    if (!ursa_touch_was_ok) {
        ESP_LOGI(TAG, "触摸读取恢复");
        ursa_touch_was_ok = true;
    }
    points = data[0] & 0x0F;
    if (points == 0) {
        return false;
    }
    *x = (uint16_t) ((data[1] & 0x0F) << 8) | data[2];
    *y = (uint16_t) ((data[3] & 0x0F) << 8) | data[4];
    if (*x >= BSP_LCD_H_RES || *y >= BSP_LCD_V_RES) {
        return false;
    }
    return true;
}

/* ES7210 选三路输入时自己切到 TDM：一帧四个 16 bit 槽。第三路接的是功放输出的
   回采（原理图网络标号 AEC），也就是板级 AEC 要的参考信号，所以这里必须选上 MIC3。
   ESP32 侧只用两个 32 bit 槽就能读到这四路 16 bit（见 ADR 0013）。 */
#define BSP_ES7210_CODEC_ADDR ES7210_CODEC_DEFAULT_ADDR
#define URSA_MIC_SELECT (ES7210_SEL_MIC1 | ES7210_SEL_MIC2 | ES7210_SEL_MIC3)

/* 采集回四路 16 bit，播放出去的两个 32 bit 槽里只有前 16 bit 是有效数据。 */
#define URSA_CAPTURE_BITS 16
#define URSA_CAPTURE_CHANNELS 4

#endif

#define URSA_PLAYBACK_BUF_SAMPLES 512
/* ESP32-S3 TRM v1.8 §§3.4.4/28.4：GDMA 24+128+16 B，I2S 64×32 bit。
 * https://documentation.espressif.com/esp32-s3_technical_reference_manual_en.pdf
 * 加上串行帧共 432 B。后续一个 1,280 B 描述符的 EOF 足以排空这些缓冲。 */
_Static_assert(URSA_AUDIO_DMA_DESCRIPTOR_BYTES >
               24 + 128 + 16 + 64 * 4 + URSA_AUDIO_DMA_FRAME_BYTES,
               "描述符必须大于下游 FIFO 与串行帧的总字节数");

static DRAM_ATTR portMUX_TYPE output_lock = portMUX_INITIALIZER_UNLOCKED;
static DRAM_ATTR StaticSemaphore_t playback_event_storage;
static DRAM_ATTR SemaphoreHandle_t playback_event;
static DRAM_ATTR struct {
    int16_t pcm[URSA_PLAYBACK_BUF_SAMPLES];
    uint8_t valid_pcm[URSA_PLAYBACK_BUF_SAMPLES];
    size_t head;
    size_t count;
    uint64_t written;
    uint64_t dequeued;
    uint64_t completed;
    uint64_t deferred;
    /* Counts of valid PCM within this clear generation, excluding playback padding. */
    uint64_t dequeued_pcm;
    uint64_t completed_pcm;
    uint64_t deferred_pcm;
    uint64_t generation;
    struct {
        void *buffer;
        uint64_t endpoint;
        uint64_t pcm_end;
        bool audible;
    } dma[URSA_AUDIO_DMA_DESCRIPTORS];
    bool ready;
    bool fault;
    bool active;
    bool speaker_enabled;
    unsigned mute_eofs;
} output;

/* The codec config uses the board's active-high amplifier enable. Both the
 * clear and the subsequent enable run in task context under output_lock. */
static void ursa_speaker_enable(bool enabled)
{
#ifdef URSA_AUDIO_OUTPUT_SELF_TEST
    test_speaker_enabled = enabled;
#else
    gpio_set_level(BSP_POWER_AMP_IO, enabled);
#endif
    output.speaker_enabled = enabled;
}

/* The only DMA writer: IDF clears before on_sent, never after it (v5.5.3). */
static bool IRAM_ATTR ursa_audio_on_sent(i2s_chan_handle_t channel,
                                       i2s_event_data_t *event, void *context)
{
    (void) channel;
    (void) context;
    bool notify = false;
    portENTER_CRITICAL_ISR(&output_lock);
    size_t index = 0;
    while (index < URSA_AUDIO_DMA_DESCRIPTORS &&
           output.dma[index].buffer != NULL && output.dma[index].buffer != event->dma_buf) {
        index++;
    }
    if (index == URSA_AUDIO_DMA_DESCRIPTORS || event->dma_buf == NULL ||
        event->size != URSA_AUDIO_DMA_DESCRIPTOR_BYTES) {
        notify = !output.fault;
        output.fault = true;
    }
    if (!output.fault) {
        output.dma[index].buffer = event->dma_buf;
        if (output.mute_eofs != 0 && --output.mute_eofs == 0) {
            notify = true;
        }
        /* EOF advances the cyclic DMA ring to the next descriptor, not this refill. */
        size_t next = (index + 1) % URSA_AUDIO_DMA_DESCRIPTORS;
        bool active = output.dma[next].buffer != NULL && output.dma[next].audible;
        notify |= output.active != active;
        output.active = active;
        if (output.deferred > output.completed) {
            output.completed = output.deferred;
            output.completed_pcm = output.deferred_pcm;
            notify = true;
        }
        /* 此 EOF 可能早于串行输出结束，等下一个描述符的 EOF 再确认排空。 */
        output.deferred = output.dma[index].endpoint;
        output.deferred_pcm = output.dma[index].pcm_end;
        size_t count = output.count < URSA_AUDIO_DMA_FRAMES
            ? output.count : URSA_AUDIO_DMA_FRAMES;
        unsigned char *dst = event->dma_buf;
        bool audible = false;
        size_t valid_pcm = 0;
        for (size_t i = 0; i < count; i++) {
            uint16_t sample = (uint16_t) output.pcm[output.head];
            valid_pcm += output.valid_pcm[output.head];
            audible |= sample != 0;
            for (int slot = 0; slot < URSA_AUDIO_DMA_SLOTS; slot++) {
                unsigned char *at = dst + i * URSA_AUDIO_DMA_FRAME_BYTES + slot * URSA_AUDIO_DMA_SLOT_BYTES;
                at[0] = 0;
                at[1] = 0;
                at[2] = (unsigned char) sample;
                at[3] = (unsigned char) (sample >> 8);
            }
            output.head = (output.head + 1) % URSA_PLAYBACK_BUF_SAMPLES;
        }
        output.count -= count;
        output.dequeued += count;
        output.dequeued_pcm += valid_pcm;
        /* Auto-clear silence, including a clear's discarded range, proves no new endpoint. */
        output.dma[index].endpoint = count ? output.dequeued : 0;
        output.dma[index].pcm_end = count ? output.dequeued_pcm : 0;
        output.dma[index].audible = audible;
        notify |= count != 0;
    }
    portEXIT_CRITICAL_ISR(&output_lock);
    /* 空闲 EOF 不唤醒任务。二值信号量保留检查状态与休眠之间的通知。 */
    if (notify) {
        BaseType_t high_task_awoken = pdFALSE;
        xSemaphoreGiveFromISR(playback_event, &high_task_awoken);
        portYIELD_FROM_ISR(high_task_awoken);
    }
    return false;
}

esp_err_t ursa_audio_wait_event(uint32_t timeout_ms)
{
    if (playback_event == NULL) {
        return ESP_ERR_INVALID_STATE;
    }
    TickType_t ticks = timeout_ms == UINT32_MAX ? portMAX_DELAY
        : (TickType_t) (((uint64_t) timeout_ms * configTICK_RATE_HZ + 999) / 1000);
    return xSemaphoreTake(playback_event, ticks) == pdTRUE ? ESP_OK : ESP_ERR_TIMEOUT;
}

void ursa_audio_notify_playback(void)
{
    if (playback_event != NULL) {
        xSemaphoreGive(playback_event);
    }
}

uint64_t ursa_audio_output_position(void)
{
    portENTER_CRITICAL(&output_lock);
    uint64_t position = output.completed;
    portEXIT_CRITICAL(&output_lock);
    return position;
}

bool ursa_audio_output_active(void)
{
    portENTER_CRITICAL(&output_lock);
    bool active = output.active && !output.fault;
    portEXIT_CRITICAL(&output_lock);
    return active;
}

uint64_t ursa_audio_generation(void)
{
    portENTER_CRITICAL(&output_lock);
    uint64_t generation = output.generation;
    portEXIT_CRITICAL(&output_lock);
    return generation;
}

uint64_t ursa_audio_mute_and_latch_pcm(void)
{
    portENTER_CRITICAL(&output_lock);
    uint64_t completed_pcm = output.completed_pcm;
    output.head = 0;
    output.count = 0;
    output.dequeued = output.written;
    output.generation++;
    output.active = false;
    output.deferred = 0;
    output.dequeued_pcm = 0;
    output.completed_pcm = 0;
    output.deferred_pcm = 0;
    for (size_t i = 0; i < URSA_AUDIO_DMA_DESCRIPTORS; i++) {
        output.dma[i].endpoint = 0;
        output.dma[i].pcm_end = 0;
        output.dma[i].audible = false;
    }
    if (output.ready) {
        ursa_speaker_enable(false);
        /* ISR 逐个清空描述符，再等一次 EOF，确认最后一个旧描述符已排空 I2S FIFO。 */
        output.mute_eofs = URSA_AUDIO_DMA_DESCRIPTORS + 1;
    }
    portEXIT_CRITICAL(&output_lock);
    ursa_audio_notify_playback();
    return completed_pcm;
}

esp_err_t ursa_audio_write_pcm_generation(const int16_t *mono, int samples, int valid_pcm,
                                         uint64_t generation, ursa_audio_range_t *accepted)
{
    if (accepted == NULL) {
        return ESP_ERR_INVALID_ARG;
    }
    *accepted = (ursa_audio_range_t) { 0 };
    if (mono == NULL || samples <= 0 || valid_pcm < 0 || valid_pcm > samples) {
        return ESP_ERR_INVALID_ARG;
    }
    TickType_t started = xTaskGetTickCount();
    while (samples > 0) {
        portENTER_CRITICAL(&output_lock);
        if (!output.ready || output.fault || generation != output.generation) {
            portEXIT_CRITICAL(&output_lock);
            return ESP_ERR_INVALID_STATE;
        }
        size_t count = output.mute_eofs == 0 ? URSA_PLAYBACK_BUF_SAMPLES - output.count : 0;
        if (count > (size_t) samples) {
            count = (size_t) samples;
        }
        if (count != 0) {
            size_t tail = (output.head + output.count) % URSA_PLAYBACK_BUF_SAMPLES;
            size_t first = count < URSA_PLAYBACK_BUF_SAMPLES - tail
                ? count : URSA_PLAYBACK_BUF_SAMPLES - tail;
            memcpy(output.pcm + tail, mono, first * sizeof(*mono));
            memcpy(output.pcm, mono + first, (count - first) * sizeof(*mono));
            size_t valid = (size_t) valid_pcm < count ? (size_t) valid_pcm : count;
            size_t first_valid = valid < first ? valid : first;
            size_t second_valid = valid - first_valid;
            memset(output.valid_pcm + tail, 1, first_valid);
            memset(output.valid_pcm + tail + first_valid, 0, first - first_valid);
            memset(output.valid_pcm, 1, second_valid);
            memset(output.valid_pcm + second_valid, 0, count - first - second_valid);
            valid_pcm -= (int) valid;
            if (!output.speaker_enabled) {
                for (size_t i = 0; i < count; i++) {
                    if (mono[i] != 0) {
                        ursa_speaker_enable(true);
                        break;
                    }
                }
            }
            if (accepted->start == accepted->end) {
                accepted->start = output.written;
            }
            output.count += count;
            output.written += count;
            accepted->end = output.written;
        }
        portEXIT_CRITICAL(&output_lock);
        mono += count;
        samples -= (int) count;
        if (samples == 0) {
            return ESP_OK;
        }
        TickType_t elapsed = xTaskGetTickCount() - started;
        TickType_t timeout = pdMS_TO_TICKS(1000);
        if (elapsed >= timeout) {
            return ESP_ERR_TIMEOUT;
        }
        /* 只有播放任务会消费通知。唤醒后在锁下复查空间和写入代数。 */
        xSemaphoreTake(playback_event, timeout - elapsed);
    }
    return ESP_OK;
}

esp_err_t ursa_audio_write(const int16_t *mono, int samples, ursa_audio_range_t *accepted)
{
    return ursa_audio_write_pcm_generation(mono, samples, samples, ursa_audio_generation(), accepted);
}

#ifndef URSA_AUDIO_OUTPUT_SELF_TEST

esp_codec_dev_handle_t ursa_microphone_new(void)
{
    const audio_codec_data_if_t *i2s_data_if = bsp_audio_get_codec_itf();
    if (i2s_data_if == NULL) {
        return NULL;
    }
    audio_codec_i2c_cfg_t i2c_cfg = {
        .port = BSP_I2C_NUM,
        .addr = BSP_ES7210_CODEC_ADDR,
        .bus_handle = bsp_i2c_get_handle(),
    };
    const audio_codec_ctrl_if_t *i2c_ctrl_if = audio_codec_new_i2c_ctrl(&i2c_cfg);
    if (i2c_ctrl_if == NULL) {
        return NULL;
    }
    es7210_codec_cfg_t es7210_cfg = {
        .ctrl_if = i2c_ctrl_if,
        .mic_selected = URSA_MIC_SELECT,
    };
    const audio_codec_if_t *es7210_dev = es7210_codec_new(&es7210_cfg);
    if (es7210_dev == NULL) {
        return NULL;
    }
    esp_codec_dev_cfg_t dev_cfg = {
        .dev_type = ESP_CODEC_DEV_TYPE_IN,
        .codec_if = es7210_dev,
        .data_if = i2s_data_if,
    };
    return esp_codec_dev_new(&dev_cfg);
}

/* 板级包初始化 ES8311 和 ES7210。采样率由调用方传入。
   播放在共享的那条 I2S 上占两个 32 bit 槽，采集用同样的槽宽读四路 16 bit，
   这样收发共用一套时钟（BCLK = 采样率 × 2 × 32）。 */
esp_err_t ursa_audio_start(int rate, int volume)
{
    i2s_std_config_t i2s;
    esp_codec_dev_sample_info_t fs;
    esp_err_t err;

    if (rate <= 0) {
        return ESP_ERR_INVALID_ARG;
    }
    err = bsp_i2c_init();
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "I2C init failed");
        return err;
    }
    i2s = (i2s_std_config_t) {
        .clk_cfg = I2S_STD_CLK_DEFAULT_CONFIG((uint32_t) rate),
        .slot_cfg = I2S_STD_PHILIP_SLOT_DEFAULT_CONFIG(I2S_DATA_BIT_WIDTH_32BIT, I2S_SLOT_MODE_STEREO),
        .gpio_cfg = {
            .mclk = BSP_I2S_MCLK,
            .bclk = BSP_I2S_SCLK,
            .ws = BSP_I2S_LCLK,
            .dout = BSP_I2S_DOUT,
            .din = BSP_I2S_DSIN,
            .invert_flags = {
                .mclk_inv = false,
                .bclk_inv = false,
                .ws_inv = false,
            },
        },
    };
    playback_event = xSemaphoreCreateBinaryStatic(&playback_event_storage);
    const i2s_event_callbacks_t callbacks = { .on_sent = ursa_audio_on_sent };
    err = bsp_audio_init(&i2s, &callbacks);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "I2S init failed");
        return err;
    }
    ursa_speaker = bsp_audio_codec_speaker_init();
    ursa_mic = ursa_microphone_new();
    if (ursa_speaker == NULL || ursa_mic == NULL) {
        ESP_LOGE(TAG, "codec init failed");
        return ESP_FAIL;
    }
    fs = (esp_codec_dev_sample_info_t) {
        .bits_per_sample = URSA_AUDIO_DMA_SLOT_BYTES * 8,
        .channel = URSA_AUDIO_DMA_SLOTS,
        .channel_mask = 0,
        .sample_rate = (uint32_t) rate,
        .mclk_multiple = 0,
    };
    if (esp_codec_dev_open(ursa_speaker, &fs) != ESP_CODEC_DEV_OK) {
        ESP_LOGE(TAG, "speaker open failed");
        return ESP_FAIL;
    }
    if (esp_codec_dev_set_out_vol(ursa_speaker, volume) != ESP_CODEC_DEV_OK) {
        ESP_LOGE(TAG, "speaker volume failed");
        return ESP_FAIL;
    }
    fs = (esp_codec_dev_sample_info_t) {
        .bits_per_sample = URSA_CAPTURE_BITS,
        .channel = URSA_CAPTURE_CHANNELS,
        .channel_mask = 0,
        .sample_rate = (uint32_t) rate,
        .mclk_multiple = 0,
    };
    if (esp_codec_dev_open(ursa_mic, &fs) != ESP_CODEC_DEV_OK) {
        ESP_LOGE(TAG, "microphone open failed");
        return ESP_FAIL;
    }
    /* 喇叭和麦克风同腔体。厂商示例的 30 dB 下，回声峰值测得 30506/32768，
       因此将麦克风增益设为 20 dB，留出余量以减少削顶失真。 */
    if (esp_codec_dev_set_in_gain(ursa_mic, 20.0f) != ESP_CODEC_DEV_OK) {
        ESP_LOGE(TAG, "microphone gain failed");
        return ESP_FAIL;
    }
    portENTER_CRITICAL(&output_lock);
    output.ready = !output.fault;
    ursa_speaker_enable(false);
    bool ready = output.ready;
    portEXIT_CRITICAL(&output_lock);
    if (!ready) {
        return ESP_ERR_INVALID_STATE;
    }
    return ESP_OK;
}

esp_err_t ursa_audio_set_volume(int volume)
{
    if (ursa_speaker == NULL) {
        return ESP_FAIL;
    }
    if (esp_codec_dev_set_out_vol(ursa_speaker, volume) != ESP_CODEC_DEV_OK) {
        return ESP_FAIL;
    }
    return ESP_OK;
}

esp_err_t ursa_audio_read(uint8_t *data, int len)
{
    if (ursa_mic == NULL || data == NULL || len <= 0) {
        return ESP_FAIL;
    }
    return esp_codec_dev_read(ursa_mic, data, len) == ESP_CODEC_DEV_OK ? ESP_OK : ESP_FAIL;
}

esp_err_t ursa_button_init(void)
{
    gpio_config_t io_conf = {
        .pin_bit_mask = (1ULL << GPIO_NUM_0),
        .mode = GPIO_MODE_INPUT,
        .pull_up_en = GPIO_PULLUP_ENABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type = GPIO_INTR_DISABLE,
    };
    return gpio_config(&io_conf);
}

int ursa_button_pressed(void)
{
    return gpio_get_level(GPIO_NUM_0) == 0 ? 1 : 0;
}
#endif
#ifdef URSA_AUDIO_OUTPUT_SELF_TEST
static void test_eof(unsigned char *dma, size_t bytes)
{
    /* IDF clears this descriptor before invoking on_sent. */
    memset(dma, 0, bytes);
    i2s_event_data_t event = { .dma_buf = dma, .size = bytes };
    assert(!ursa_audio_on_sent(NULL, &event, NULL));
}

static void test_final_fifo_drain_notifies_playback(void)
{
    unsigned char dma[URSA_AUDIO_DMA_DESCRIPTORS][URSA_AUDIO_DMA_DESCRIPTOR_BYTES];
    int16_t pcm[] = { 1 };
    ursa_audio_range_t accepted;
    output.ready = true;
    assert(ursa_audio_wait_event(5) == ESP_ERR_TIMEOUT);
    ursa_audio_notify_playback();
    ursa_audio_notify_playback();
    assert(ursa_audio_wait_event(0) == ESP_OK);
    assert(ursa_audio_wait_event(0) == ESP_ERR_TIMEOUT);
    assert(ursa_audio_write(pcm, 1, &accepted) == ESP_OK);
    for (size_t i = 0; i < URSA_AUDIO_DMA_DESCRIPTORS; i++) {
        test_eof(dma[i], sizeof(dma[i]));
    }
    assert(ursa_audio_wait_event(0) == ESP_OK);
    test_eof(dma[0], sizeof(dma[0]));
    assert(ursa_audio_output_position() == 0);
    assert(ursa_audio_wait_event(0) == ESP_OK);
    assert(ursa_audio_wait_event(0) == ESP_ERR_TIMEOUT);

    /* 仅额外一次 EOF 证明 FIFO 排空，且这一事件必须自己唤醒播放任务。 */
    test_eof(dma[1], sizeof(dma[1]));
    assert(ursa_audio_output_position() == accepted.end);
    assert(ursa_audio_wait_event(0) == ESP_OK);
    test_eof(dma[2], sizeof(dma[2]));
    assert(ursa_audio_wait_event(0) == ESP_ERR_TIMEOUT);
    memset(&output, 0, sizeof(output));
}

static void test_short_audio_activity(void)
{
    unsigned char dma[URSA_AUDIO_DMA_DESCRIPTORS][URSA_AUDIO_DMA_DESCRIPTOR_BYTES];
    int16_t pcm[2 * URSA_AUDIO_DMA_FRAMES];
    for (size_t i = 0; i < sizeof(pcm) / sizeof(*pcm); i++) {
        pcm[i] = 1;
    }
    ursa_audio_range_t accepted;
    output.ready = true;
    assert(ursa_audio_write(pcm, sizeof(pcm) / sizeof(*pcm), &accepted) == ESP_OK);
    for (size_t i = 0; i + 1 < URSA_AUDIO_DMA_DESCRIPTORS; i++) {
        test_eof(dma[i], sizeof(dma[i]));
        assert(!ursa_audio_output_active());
    }
    test_eof(dma[URSA_AUDIO_DMA_DESCRIPTORS - 1], sizeof(dma[0]));
    assert(ursa_audio_output_active());
    assert(ursa_audio_output_position() == 0);
    test_eof(dma[0], sizeof(dma[0]));
    assert(ursa_audio_output_active());
    assert(ursa_audio_output_position() == 0);
    test_eof(dma[1], sizeof(dma[1]));
    assert(!ursa_audio_output_active());
    assert(ursa_audio_output_position() == URSA_AUDIO_DMA_FRAMES);
    test_eof(dma[2], sizeof(dma[2]));
    assert(ursa_audio_output_position() == accepted.end);
    memset(&output, 0, sizeof(output));
}

static void test_clear_mutes_loaded_dma_and_rejects_stale_writes(void)
{
    unsigned char dma[URSA_AUDIO_DMA_DESCRIPTORS][URSA_AUDIO_DMA_DESCRIPTOR_BYTES];
    int16_t pcm[] = { 0x1234 };
    ursa_audio_range_t accepted;
    output.ready = true;
    assert(ursa_audio_write(pcm, 1, &accepted) == ESP_OK);
    test_eof(dma[0], sizeof(dma[0]));
    assert(dma[0][2] == 0x34);
    assert(test_speaker_enabled);
    uint64_t stale = ursa_audio_generation();
    ursa_audio_mute_and_latch_pcm();
    assert(ursa_audio_wait_event(0) == ESP_OK);
    assert(!test_speaker_enabled);
    assert(!ursa_audio_output_active());
    assert(ursa_audio_write_pcm_generation(pcm, 1, 1, stale, &accepted) == ESP_ERR_INVALID_STATE);
    for (size_t i = 1; i <= URSA_AUDIO_DMA_DESCRIPTORS; i++) {
        test_eof(dma[i % URSA_AUDIO_DMA_DESCRIPTORS], sizeof(dma[0]));
        assert(ursa_audio_output_position() == 0);
        assert(!test_speaker_enabled);
        assert(ursa_audio_wait_event(0) == ESP_ERR_TIMEOUT);
    }
    assert(ursa_audio_write(pcm, 1, &accepted) == ESP_ERR_TIMEOUT);
    assert(accepted.start == accepted.end);
    test_eof(dma[1], sizeof(dma[1]));
    assert(ursa_audio_wait_event(0) == ESP_OK);
    int16_t silence = 0;
    assert(ursa_audio_write(&silence, 1, &accepted) == ESP_OK);
    assert(accepted.start == 1 && accepted.end == 2);
    assert(!test_speaker_enabled);
    assert(ursa_audio_write(pcm, 1, &accepted) == ESP_OK);
    assert(test_speaker_enabled);
    size_t i = 2;
    for (; i < 2 + URSA_AUDIO_DMA_DESCRIPTORS + 1; i++) {
        test_eof(dma[i % URSA_AUDIO_DMA_DESCRIPTORS], sizeof(dma[0]));
        assert(ursa_audio_output_position() == 0);
    }
    test_eof(dma[i % URSA_AUDIO_DMA_DESCRIPTORS], sizeof(dma[0]));
    assert(ursa_audio_output_position() == accepted.end);
    memset(&output, 0, sizeof(output));
}

static void test_eof_during_write(void)
{
    static unsigned char dma[URSA_AUDIO_DMA_DESCRIPTOR_BYTES];
    test_eof(dma, sizeof(dma));
}

static void test_write_reports_one_range_across_refills(void)
{
    int16_t pcm[URSA_PLAYBACK_BUF_SAMPLES + 1] = { 0x1234 };
    ursa_audio_range_t accepted;
    output.ready = true;
    test_wait_hook = test_eof_during_write;
    assert(ursa_audio_write(pcm, sizeof(pcm) / sizeof(*pcm), &accepted) == ESP_OK);
    assert(accepted.start == 0 && accepted.end == sizeof(pcm) / sizeof(*pcm));
    memset(&output, 0, sizeof(output));
}

static void test_clear_during_write(void)
{
    assert(ursa_audio_mute_and_latch_pcm() == 0);
}

static void test_write_reports_accepted_range(void)
{
    int16_t pcm[URSA_PLAYBACK_BUF_SAMPLES + 1] = { 0x1234 };
    ursa_audio_range_t accepted;
    output.ready = true;
    uint64_t generation = ursa_audio_generation();

    int samples = sizeof(pcm) / sizeof(*pcm);
    assert(ursa_audio_write_pcm_generation(pcm, 3, 3, generation, &accepted) == ESP_OK);
    assert(accepted.start == 0 && accepted.end == 3);
    assert(ursa_audio_write_pcm_generation(pcm, samples, samples, generation, &accepted) == ESP_ERR_TIMEOUT);
    assert(accepted.start == 3 && accepted.end == URSA_PLAYBACK_BUF_SAMPLES);
    assert(ursa_audio_write_pcm_generation(pcm, 1, 1, generation, &accepted) == ESP_ERR_TIMEOUT);
    assert(accepted.start == 0 && accepted.end == 0);

    unsigned char dma[URSA_AUDIO_DMA_DESCRIPTORS][URSA_AUDIO_DMA_DESCRIPTOR_BYTES];
    test_eof(dma[0], sizeof(dma[0]));
    test_wait_hook = test_clear_during_write;
    assert(ursa_audio_write_pcm_generation(pcm, samples, samples, generation, &accepted) == ESP_ERR_INVALID_STATE);
    assert(accepted.start == URSA_PLAYBACK_BUF_SAMPLES);
    assert(accepted.end == URSA_PLAYBACK_BUF_SAMPLES + URSA_AUDIO_DMA_FRAMES);
    uint64_t next_start = accepted.end;
    assert(!test_speaker_enabled);
    assert(ursa_audio_write_pcm_generation(pcm, 1, 1, generation, &accepted) == ESP_ERR_INVALID_STATE);
    assert(accepted.start == 0 && accepted.end == 0);

    for (size_t i = 1; i <= URSA_AUDIO_DMA_DESCRIPTORS + 1; i++) {
        test_eof(dma[i % URSA_AUDIO_DMA_DESCRIPTORS], sizeof(dma[0]));
    }
    assert(ursa_audio_write(pcm, 1, &accepted) == ESP_OK);
    assert(accepted.start == next_start && accepted.end == next_start + 1);
    assert(ursa_audio_write(NULL, 1, &accepted) == ESP_ERR_INVALID_ARG);
    assert(accepted.start == 0 && accepted.end == 0);
    memset(&output, 0, sizeof(output));
}

static void test_multiple_writes_require_each_drain(void)
{
    unsigned char dma[URSA_AUDIO_DMA_DESCRIPTORS][URSA_AUDIO_DMA_DESCRIPTOR_BYTES];
    int16_t pcm[URSA_AUDIO_DMA_FRAMES + 80] = { 0x1234, -1 };
    pcm[URSA_AUDIO_DMA_FRAMES + 79] = 0x56;
    ursa_audio_range_t first;
    ursa_audio_range_t second;
    output.ready = true;
    assert(ursa_audio_write(pcm, sizeof(pcm) / sizeof(*pcm), &first) == ESP_OK);
    test_eof(dma[0], sizeof(dma[0]));
    assert(dma[0][2] == 0x34 && dma[0][3] == 0x12);
    assert(dma[0][6] == 0x34 && dma[0][7] == 0x12);
    assert(dma[0][10] == 0xff && dma[0][11] == 0xff);
    test_eof(dma[1], sizeof(dma[1]));
    assert(dma[1][79 * URSA_AUDIO_DMA_FRAME_BYTES + 2] == 0x56);
    assert(dma[1][80 * URSA_AUDIO_DMA_FRAME_BYTES + 2] == 0);

    assert(ursa_audio_write(pcm, sizeof(pcm) / sizeof(*pcm), &second) == ESP_OK);
    assert(second.start == first.end);
    test_eof(dma[2], sizeof(dma[2]));
    test_eof(dma[3], sizeof(dma[3]));
    test_eof(dma[0], sizeof(dma[0]));
    /* 第一个描述符的末尾此时可能还留在 GDMA/I2S FIFO。 */
    assert(ursa_audio_output_position() == 0);
    test_eof(dma[1], sizeof(dma[1]));
    assert(ursa_audio_output_position() == URSA_AUDIO_DMA_FRAMES);
    test_eof(dma[2], sizeof(dma[2]));
    assert(ursa_audio_output_position() == first.end);
    test_eof(dma[3], sizeof(dma[3]));
    assert(ursa_audio_output_position() == first.end + URSA_AUDIO_DMA_FRAMES);
    test_eof(dma[0], sizeof(dma[0]));
    assert(ursa_audio_output_position() == second.end);

    /* DMA 几何异常应锁存故障，且不能推进排空位置。 */
    test_eof(dma[1], sizeof(dma[1]) - URSA_AUDIO_DMA_FRAME_BYTES);
    assert(ursa_audio_output_position() == second.end);
    assert(ursa_audio_write(pcm, 1, &second) == ESP_ERR_INVALID_STATE);
    assert(second.start == 0 && second.end == 0);
    memset(&output, 0, sizeof(output));
}

static void test_mute_latches_only_pcm_past_fifo(void)
{
    unsigned char dma[URSA_AUDIO_DMA_DESCRIPTORS][URSA_AUDIO_DMA_DESCRIPTOR_BYTES];
    int16_t frame[URSA_AUDIO_DMA_FRAMES] = { 1 };
    ursa_audio_range_t accepted;
    output.ready = true;
    assert(ursa_audio_write(frame, 1, &accepted) == ESP_OK);
    assert(test_speaker_enabled);
    assert(ursa_audio_mute_and_latch_pcm() == 0);
    memset(&output, 0, sizeof(output));

    output.ready = true;
    uint64_t generation = ursa_audio_generation();
    /* One descriptor mixes input PCM with synthetic fade. More PCM follows. */
    assert(ursa_audio_write_pcm_generation(frame, URSA_AUDIO_DMA_FRAMES, 80, generation, &accepted) == ESP_OK);
    assert(ursa_audio_write(frame, URSA_AUDIO_DMA_FRAMES, &accepted) == ESP_OK);
    for (size_t i = 0; i < URSA_AUDIO_DMA_DESCRIPTORS; i++) {
        test_eof(dma[i], sizeof(dma[i]));
    }
    test_eof(dma[0], sizeof(dma[0]));
    test_eof(dma[1], sizeof(dma[1]));
    assert(ursa_audio_write(frame, 1, &accepted) == ESP_OK);
    /* Only the first descriptor is confirmed. The second is in the FIFO margin,
       and the last write is still in the board's software queue. */
    assert(ursa_audio_output_position() == URSA_AUDIO_DMA_FRAMES);
    assert(ursa_audio_mute_and_latch_pcm() == 80);
    test_eof(dma[2], sizeof(dma[2]));
    assert(ursa_audio_mute_and_latch_pcm() == 0);
    assert(ursa_audio_wait_event(0) == ESP_OK);
    memset(&output, 0, sizeof(output));
}

int main(void)
{
    playback_event = xSemaphoreCreateBinaryStatic(&playback_event_storage);
    test_final_fifo_drain_notifies_playback();
    test_mute_latches_only_pcm_past_fifo();
    test_write_reports_one_range_across_refills();
    test_write_reports_accepted_range();
    test_clear_mutes_loaded_dma_and_rejects_stale_writes();
    test_short_audio_activity();
    test_multiple_writes_require_each_drain();
    puts("Ursa audio output self-test passed (4 x 10 ms DMA, accepted ranges, mute, drain and ISR wake)");
    return 0;
}
#endif
