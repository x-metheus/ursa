#include "esp_codec_dev.h"
#include "esp_codec_dev_defaults.h"
#include "es7210_adc.h"
#include "esp_err.h"
#include "esp_heap_caps.h"
#include "esp_log.h"
#include "esp_lcd_panel_ops.h"
#include "esp_lcd_touch.h"
#include "esp_rom_sys.h"
#include "driver/i2c_master.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#include "bsp/display.h"
#include "bsp/esp-bsp.h"
#include "bsp/touch.h"

static const char *TAG = "ursa";
static esp_codec_dev_handle_t ursa_speaker;
static esp_codec_dev_handle_t ursa_mic;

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

/* BQ27220 与触摸、音频共用新 I2C 驱动；现成 bq27220 组件使用旧 i2c_bus。 */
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

esp_lcd_panel_handle_t ursa_display_new(void)
{
    bsp_display_config_t cfg = {
        .max_transfer_sz = BSP_LCD_H_RES * BSP_LCD_V_RES * (BSP_LCD_BITS_PER_PIXEL / 8),
    };
    esp_lcd_panel_handle_t panel = NULL;
    esp_lcd_panel_io_handle_t io = NULL;
    if (bsp_display_new(&cfg, &panel, &io) != ESP_OK) {
        return NULL;
    }
    bsp_display_brightness_init();
    bsp_display_brightness_set(80);
    return panel;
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

/* 喇叭开成两槽 32 bit，一个采样周期是 8 字节：左槽 4 字节 + 右槽 4 字节。 */
#define URSA_SLOT_BYTES 4
#define URSA_PLAYBACK_SLOTS 2
#define URSA_PLAYBACK_SAMPLE_BYTES (URSA_SLOT_BYTES * URSA_PLAYBACK_SLOTS)

/* 播放缓冲在 ursa_audio_start 里一次分配好，音频线程只往里填，运行期不再碰堆。
   一帧 20ms = 320 采样 × 8 字节 = 2560 字节，4 KiB 装得下一帧还有余量。 */
#define URSA_PLAYBACK_BUF_BYTES 4096
#define URSA_PLAYBACK_BUF_SAMPLES (URSA_PLAYBACK_BUF_BYTES / URSA_PLAYBACK_SAMPLE_BYTES)

/* 独立播放线程是唯一写入者：指针只在 ursa_audio_start 的初始化阶段赋值，
   之后只读，所以填缓冲这一步不需要锁，也不会出现 realloc 把正在写的指针换掉。
   要 DMA 能直接读的内存，4 KiB 留在片内，不去占 PSRAM 带宽。 */
static unsigned char *playback;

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
    err = bsp_audio_init(&i2s);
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
        .bits_per_sample = 32,
        .channel = 2,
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
    /* 20 dB 而不是厂商示例的 30 dB：喇叭和麦克风同腔体，30 dB 时回声把
       麦克风推到削顶（峰值 30506/32768），削顶是非线性失真，板级 AEC 的
       线性模型消不掉，残余回声反而越过服务端门限、把应答打断。消完回声
       之后由 `ursa_afe` 的 `afe_linear_gain` 把人声电平补回来。 */
    if (esp_codec_dev_set_in_gain(ursa_mic, 20.0f) != ESP_CODEC_DEV_OK) {
        ESP_LOGE(TAG, "microphone gain failed");
        return ESP_FAIL;
    }
    /* 播放缓冲在启动时一次分好：音频线程每 20ms 只填数据，运行期零分配，
       不会出现 realloc 把正在写的指针换掉。重复 start 沿用已有缓冲。 */
    if (playback == NULL) {
        playback = (unsigned char *) heap_caps_aligned_alloc(
            4, URSA_PLAYBACK_BUF_BYTES, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
        if (playback == NULL) {
            ESP_LOGE(TAG, "播放缓冲没有分到 %d 字节", URSA_PLAYBACK_BUF_BYTES);
            return ESP_ERR_NO_MEM;
        }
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

/* 单声道样本按两槽 32 bit 展开填进 `dst`，返回写满的字节数。 */
static size_t playback_fill(unsigned char *dst, const int16_t *mono, int samples)
{
    for (int i = 0; i < samples; i++) {
        unsigned char hi = (unsigned char) (mono[i] & 0xff);
        unsigned char lo = (unsigned char) ((uint16_t) mono[i] >> 8);
        unsigned char *sample = dst + (size_t) i * URSA_PLAYBACK_SAMPLE_BYTES;
        for (int slot = 0; slot < URSA_PLAYBACK_SLOTS; slot++) {
            unsigned char *at = sample + slot * URSA_SLOT_BYTES;
            at[0] = 0;
            at[1] = 0;
            at[2] = hi;
            at[3] = lo;
        }
    }
    return (size_t) samples * URSA_PLAYBACK_SAMPLE_BYTES;
}

/* 单声道样本写进那条两槽 32 bit 的 I2S。喇叭一个采样周期是 8 字节，
   所以一个样本要占满两个槽：两个槽都放同一个样本、都左对齐到高 16 bit。
   ES8311 是单声道 DAC，两个槽一样，取哪一路都对。
   写满整帧很要紧：只写一个槽的话 I2S 按位钟照样走完一帧，
   剩下的靠 DMA auto-clear 补零，实际播出的是降了一半速率的声音。 */
esp_err_t ursa_audio_write(const int16_t *mono, int samples)
{
    if (ursa_speaker == NULL || mono == NULL || samples <= 0) {
        return ESP_FAIL;
    }
    if (playback == NULL) {
        ESP_LOGE(TAG, "播放缓冲未初始化，先调用 ursa_audio_start");
        return ESP_ERR_INVALID_STATE;
    }
    /* 一帧 20ms（320 采样 = 2560 字节）一次写完；调用方给了更大的块时
       按预分配容量切片续写，仍然不碰堆。 */
    while (samples > 0) {
        int chunk = samples < (int) URSA_PLAYBACK_BUF_SAMPLES
            ? samples
            : (int) URSA_PLAYBACK_BUF_SAMPLES;
        size_t len = playback_fill(playback, mono, chunk);
        if (esp_codec_dev_write(ursa_speaker, playback, (int) len) != ESP_CODEC_DEV_OK) {
            return ESP_FAIL;
        }
        mono += chunk;
        samples -= chunk;
    }
    return ESP_OK;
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
