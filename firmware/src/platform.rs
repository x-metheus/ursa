use std::rc::Rc;

use esp_idf_svc::sys::{esp_lcd_panel_draw_bitmap, esp_lcd_panel_handle_t, ESP_OK};

const WIDTH: usize = 360;
const HEIGHT: usize = 360;
// PSRAM 不能直接 DMA。两条内部条带交替填充，复用前显式等 SPI 完成。
const BAND_ROWS: usize = 15;
const PIXEL_BYTES: usize =
    core::mem::size_of::<slint::platform::software_renderer::Rgb565BigEndianPixel>();
const BAND_BYTES: usize = WIDTH * BAND_ROWS * PIXEL_BYTES;

extern "C" {
    fn ursa_display_new() -> esp_lcd_panel_handle_t;
    fn ursa_touch_new() -> *mut core::ffi::c_void;
    fn ursa_display_wait_idle() -> esp_idf_svc::sys::esp_err_t;
    fn ursa_touch_read(touch: *mut core::ffi::c_void, x: *mut u16, y: *mut u16) -> bool;
}

pub struct Panel {
    handle: esp_lcd_panel_handle_t,
    touch: *mut core::ffi::c_void,
    window: Rc<slint::platform::software_renderer::MinimalSoftwareWindow>,
    band: [*mut u8; 2],
}

impl Panel {
    pub fn new() -> Box<Self> {
        let handle = unsafe { ursa_display_new() };
        if handle.is_null() {
            panic!("屏幕没有点亮");
        }
        let touch = unsafe { ursa_touch_new() };
        let window = slint::platform::software_renderer::MinimalSoftwareWindow::new(
            slint::platform::software_renderer::RepaintBufferType::ReusedBuffer,
        );
        window.set_size(slint::PhysicalSize::new(WIDTH as u32, HEIGHT as u32));
        let band = [dma_band(), dma_band()];
        if band[0].is_null() || band[1].is_null() {
            panic!("没有足够的内部内存留显示条带");
        }
        Box::new(Self {
            handle,
            touch,
            window,
            band,
        })
    }
}

fn dma_band() -> *mut u8 {
    unsafe {
        esp_idf_svc::sys::heap_caps_aligned_alloc(
            4,
            BAND_BYTES,
            esp_idf_svc::sys::MALLOC_CAP_DMA | esp_idf_svc::sys::MALLOC_CAP_INTERNAL,
        )
        .cast()
    }
}

impl slint::platform::Platform for Panel {
    fn create_window_adapter(
        &self,
    ) -> Result<Rc<dyn slint::platform::WindowAdapter>, slint::PlatformError> {
        Ok(self.window.clone())
    }

    fn duration_since_start(&self) -> core::time::Duration {
        core::time::Duration::from_micros(unsafe { esp_idf_svc::sys::esp_timer_get_time() } as u64)
    }

    fn run_event_loop(&self) -> Result<(), slint::PlatformError> {
        let pixels = WIDTH * HEIGHT;
        // 这块屏要的是高字节在前的 RGB565。直接画进这个格式，
        // 局部重画才不会把上一帧的字节再翻一次，字边和底色才会稳。
        let mut buffer = unsafe {
            let ptr = esp_idf_svc::sys::heap_caps_malloc(
                pixels
                    * core::mem::size_of::<slint::platform::software_renderer::Rgb565BigEndianPixel>(
                    ),
                esp_idf_svc::sys::MALLOC_CAP_SPIRAM | esp_idf_svc::sys::MALLOC_CAP_8BIT,
            );
            if ptr.is_null() {
                return Err(slint::PlatformError::Other("没有足够的显示缓冲".into()));
            }
            core::slice::from_raw_parts_mut(
                ptr.cast::<slint::platform::software_renderer::Rgb565BigEndianPixel>(),
                pixels,
            )
        };
        let mut touch_down = false;
        let mut last = slint::LogicalPosition::default();
        let mut full_refresh = false;

        loop {
            let iteration_started = std::time::Instant::now();
            slint::platform::update_timers_and_animations();

            if !self.touch.is_null() {
                let mut x = 0u16;
                let mut y = 0u16;
                let pressed = unsafe { ursa_touch_read(self.touch, &mut x, &mut y) };
                if pressed {
                    last = slint::PhysicalPosition::new(x as i32, y as i32)
                        .to_logical(self.window.scale_factor());
                    if !touch_down {
                        self.window
                            .dispatch_event(slint::platform::WindowEvent::PointerPressed {
                                position: last,
                                button: slint::platform::PointerEventButton::Left,
                            });
                    }
                    self.window
                        .dispatch_event(slint::platform::WindowEvent::PointerMoved {
                            position: last,
                        });
                    touch_down = true;
                } else if touch_down {
                    self.window
                        .dispatch_event(slint::platform::WindowEvent::PointerReleased {
                            position: last,
                            button: slint::platform::PointerEventButton::Left,
                        });
                    self.window
                        .dispatch_event(slint::platform::WindowEvent::PointerExited);
                    touch_down = false;
                }
            }

            let mut draw_error = ESP_OK;
            let mut drain_error = ESP_OK;
            self.window.draw_if_needed(|renderer| {
                #[cfg(feature = "face-debug")]
                let debug_started = std::time::Instant::now();
                let damage = renderer.render(&mut buffer, WIDTH);
                #[cfg(feature = "face-debug")]
                let debug_rendered = std::time::Instant::now();
                // iter() 在 Slint 1.18 会分配 Vec；包围框覆盖全部 damage 且无需分配。
                let origin = damage.bounding_box_origin();
                let size = damage.bounding_box_size();
                let (x, y, right, bottom) = if full_refresh {
                    (0, 0, WIDTH, HEIGHT)
                } else {
                    // 偶数列边界让每条 RGB565 DMA 长度保持 4 字节对齐。
                    (
                        (origin.x.max(0) as usize).min(WIDTH) & !1,
                        (origin.y.max(0) as usize).min(HEIGHT),
                        ((origin.x as i64 + size.width as i64).clamp(0, WIDTH as i64) as usize + 1)
                            & !1,
                        (origin.y as i64 + size.height as i64).clamp(0, HEIGHT as i64) as usize,
                    )
                };
                if x >= right || y >= bottom {
                    return;
                }
                let width = right - x;
                let band_rows = WIDTH * BAND_ROWS / width;
                let mut pending = false;
                for (index, top) in (y..bottom).step_by(band_rows).enumerate() {
                    let rows = band_rows.min(bottom - top);
                    let band = self.band[index % 2];
                    unsafe {
                        for row in 0..rows {
                            core::ptr::copy_nonoverlapping(
                                buffer.as_ptr().add((top + row) * WIDTH + x).cast::<u8>(),
                                band.add(row * width * PIXEL_BYTES),
                                width * PIXEL_BYTES,
                            );
                        }
                    }
                    if pending {
                        drain_error = unsafe { ursa_display_wait_idle() };
                        if drain_error != ESP_OK {
                            return;
                        }
                    }
                    draw_error = unsafe {
                        esp_lcd_panel_draw_bitmap(
                            self.handle,
                            x as i32,
                            top as i32,
                            right as i32,
                            (top + rows) as i32,
                            band.cast(),
                        )
                    };
                    // 失败也可能已经排入部分 DMA，仍须 drain 后才能重用条带。
                    pending = true;
                    if draw_error != ESP_OK {
                        break;
                    }
                }
                if pending {
                    drain_error = unsafe { ursa_display_wait_idle() };
                }
                #[cfg(feature = "face-debug")]
                if draw_error == ESP_OK && drain_error == ESP_OK {
                    crate::face_debug::drawn(debug_started, debug_rendered);
                }
            });
            if drain_error != ESP_OK {
                return Err(slint::PlatformError::Other(
                    format!("等待刷屏完成失败 {drain_error}").into(),
                ));
            }
            if draw_error != ESP_OK {
                log::error!("刷屏失败 {draw_error}");
                // Slint 已消费 damage；失败后从保留的帧缓冲完整补送。
                full_refresh = true;
                self.window.request_redraw();
            } else {
                full_refresh = false;
            }

            let poll_deadline =
                core::time::Duration::from_millis(16).saturating_sub(iteration_started.elapsed());
            let sleep = slint::platform::duration_until_next_timer_update()
                .map_or(poll_deadline, |timer| timer.min(poll_deadline));
            // 过期帧也让出至少一个 RTOS tick，避免饿死音频和 idle task。
            std::thread::sleep(sleep.max(core::time::Duration::from_millis(1)));
        }
    }
}
