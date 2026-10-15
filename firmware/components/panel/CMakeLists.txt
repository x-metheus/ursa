idf_component_register(
    SRCS "esp32_s3_touch_lcd_1_85B.c" "ursa_board.c" ${SRC_VER}
    INCLUDE_DIRS "include" "include/bsp"
    PRIV_INCLUDE_DIRS "priv_include"
    REQUIRES fatfs esp_driver_i2c esp_driver_gpio esp_lcd i2c_bus qmi8658 pcf85063a esp_codec_dev
    PRIV_REQUIRES esp_timer spiffs esp_psram
)

target_compile_definitions(${COMPONENT_LIB} PUBLIC BSP_CONFIG_NO_GRAPHIC_LIB=1)