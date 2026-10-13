use std::rc::Rc;

use esp_idf_svc::sys::{
    esp_lcd_panel_draw_bitmap, esp_lcd_panel_handle_t, ESP_OK,
};

const WIDTH: usize = 360;
const HEIGHT: usize = 360;

extern "C" {
    fn ursa_display_new() -> esp_lcd_panel_handle_t;
    fn ursa_touch_new() -> *mut core::ffi::c_void;
    fn ursa_touch_read(touch: *mut core::ffi::c_void, x: *mut u16, y: *mut u16) -> bool;
}

pub struct Panel {
    handle: esp_lcd_panel_handle_t,
    touch: *mut core::ffi::c_void,
    window: Rc<slint::platform::software_renderer::MinimalSoftwareWindow>,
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
        Box::new(Self {
            handle,
            touch,
            window,
        })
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
                    * core::mem::size_of::<
                        slint::platform::software_renderer::Rgb565BigEndianPixel,
                    >(),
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
                        self.window.dispatch_event(
                            slint::platform::WindowEvent::PointerPressed {
                                position: last,
                                button: slint::platform::PointerEventButton::Left,
                            },
                        );
                    }
                    self.window
                        .dispatch_event(slint::platform::WindowEvent::PointerMoved { position: last });
                    touch_down = true;
                } else if touch_down {
                    self.window.dispatch_event(
                        slint::platform::WindowEvent::PointerReleased {
                            position: last,
                            button: slint::platform::PointerEventButton::Left,
                        },
                    );
                    self.window
                        .dispatch_event(slint::platform::WindowEvent::PointerExited);
                    touch_down = false;
                }
            }

            self.window.draw_if_needed(|renderer| {
                renderer.render(&mut buffer, WIDTH);
                let drawn = unsafe {
                    esp_lcd_panel_draw_bitmap(
                        self.handle,
                        0,
                        0,
                        WIDTH as i32,
                        HEIGHT as i32,
                        buffer.as_ptr().cast(),
                    )
                };
                if drawn != ESP_OK {
                    log::error!("刷屏失败 {drawn}");
                }
            });

            std::thread::sleep(core::time::Duration::from_millis(16));
        }
    }
}
