#include "esp_lcd_panel_ops.h"
#include "esp_lcd_touch.h"

#include "bsp/display.h"
#include "bsp/esp-bsp.h"
#include "bsp/touch.h"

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
