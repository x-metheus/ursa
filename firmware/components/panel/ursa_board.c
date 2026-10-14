#include "esp_codec_dev.h"
#include "esp_err.h"
#include "esp_log.h"
#include "esp_lcd_panel_ops.h"
#include "esp_lcd_touch.h"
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

/* 板级包初始化 ES8311 和 ES7210。ES7210 默认两路麦，所以 I2S 用立体声；采样率由调用方传入。 */
esp_err_t ursa_audio_start(int rate, int channels, int volume)
{
    i2s_slot_mode_t slot_mode;
    i2s_std_config_t i2s;
    esp_codec_dev_sample_info_t fs;
    esp_err_t err;

    if (rate <= 0 || channels <= 0 || channels > 2) {
        return ESP_ERR_INVALID_ARG;
    }
    err = bsp_i2c_init();
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "I2C init failed");
        return err;
    }
    slot_mode = channels > 1 ? I2S_SLOT_MODE_STEREO : I2S_SLOT_MODE_MONO;
    i2s = (i2s_std_config_t) {
        .clk_cfg = I2S_STD_CLK_DEFAULT_CONFIG((uint32_t) rate),
        .slot_cfg = I2S_STD_PHILIP_SLOT_DEFAULT_CONFIG(I2S_DATA_BIT_WIDTH_16BIT, slot_mode),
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
    ursa_mic = bsp_audio_codec_microphone_init();
    if (ursa_speaker == NULL || ursa_mic == NULL) {
        ESP_LOGE(TAG, "codec init failed");
        return ESP_FAIL;
    }
    fs = (esp_codec_dev_sample_info_t) {
        .bits_per_sample = 16,
        .channel = (uint8_t) channels,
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
    if (esp_codec_dev_open(ursa_mic, &fs) != ESP_CODEC_DEV_OK) {
        ESP_LOGE(TAG, "microphone open failed");
        return ESP_FAIL;
    }
    if (esp_codec_dev_set_in_gain(ursa_mic, 30.0f) != ESP_CODEC_DEV_OK) {
        ESP_LOGE(TAG, "microphone gain failed");
        return ESP_FAIL;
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

esp_err_t ursa_audio_write(uint8_t *data, int len)
{
    if (ursa_speaker == NULL || data == NULL || len <= 0) {
        return ESP_FAIL;
    }
    return esp_codec_dev_write(ursa_speaker, data, len) == ESP_CODEC_DEV_OK ? ESP_OK : ESP_FAIL;
}
