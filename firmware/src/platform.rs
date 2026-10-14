use std::rc::Rc;

use esp_idf_svc::sys::{esp_lcd_panel_draw_bitmap, esp_lcd_panel_handle_t, ESP_OK};

const WIDTH: usize = 360;
const HEIGHT: usize = 360;
// 整帧在 PSRAM 里。SPI 不能直接 DMA 这块内存，驱动会再要一块内部 DMA 缓冲；
// 喇叭和麦占掉那块内存后，整帧拷贝就失败。先留两条内部条带，一条在送、另一条在填。
const BAND_ROWS: usize = 15;
const PIXEL_BYTES: usize =
    core::mem::size_of::<slint::platform::software_renderer::Rgb565BigEndianPixel>();
const BAND_BYTES: usize = WIDTH * BAND_ROWS * PIXEL_BYTES;

extern "C" {
    fn ursa_display_new() -> esp_lcd_panel_handle_t;
    fn ursa_touch_new() -> *mut core::ffi::c_void;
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

        loop {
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

            let handle = self.handle;
            let band = self.band;
            self.window.draw_if_needed(|renderer| {
                renderer.render(&mut buffer, WIDTH);
                let pixels = buffer.as_ptr();
                for (index, y) in (0..HEIGHT).step_by(BAND_ROWS).enumerate() {
                    let rows = BAND_ROWS.min(HEIGHT - y);
                    let slot = index % 2;
                    let drawn = unsafe {
                        core::ptr::copy_nonoverlapping(
                            pixels.add(y * WIDTH).cast::<u8>(),
                            band[slot],
                            rows * WIDTH * PIXEL_BYTES,
                        );
                        esp_lcd_panel_draw_bitmap(
                            handle,
                            0,
                            y as i32,
                            WIDTH as i32,
                            (y + rows) as i32,
                            band[slot].cast(),
                        )
                    };
                    if drawn != ESP_OK {
                        log::error!("刷屏失败 {drawn}");
                        break;
                    }
                }
            });

            std::thread::sleep(core::time::Duration::from_millis(16));
        }
    }
}
