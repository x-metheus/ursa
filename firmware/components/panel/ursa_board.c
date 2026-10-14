#include "esp_codec_dev.h"
#include "esp_err.h"
#include "esp_log.h"
#include "esp_lcd_panel_ops.h"
#include "esp_lcd_touch.h"

#include "bsp/display.h"
#include "bsp/esp-bsp.h"
#include "bsp/touch.h"

static const char *TAG = "ursa";
static esp_codec_dev_handle_t ursa_speaker;
static esp_codec_dev_handle_t ursa_mic;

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
    return touch;
}

bool ursa_touch_read(esp_lcd_touch_handle_t touch, uint16_t *x, uint16_t *y)
{
    uint16_t xs[1] = {0};
    uint16_t ys[1] = {0};
    uint8_t points = 0;
    esp_lcd_touch_read_data(touch);
    if (!esp_lcd_touch_get_coordinates(touch, xs, ys, NULL, &points, 1) || points == 0) {
        return false;
    }
    *x = xs[0];
    *y = ys[0];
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
