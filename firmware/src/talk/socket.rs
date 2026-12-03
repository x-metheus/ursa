//! ESP-IDF WebSocket adapter. The esp-idf-svc wrapper exposes individual
//! chunks as text and omits payload offsets and FIN from its events.

use std::ffi::{c_void, CString};
use std::sync::Arc;
use std::time::Instant;

use esp_idf_svc::hal::delay::TickType;
use esp_idf_svc::sys::{self, EspError};

use protocol::voice::{VoiceEvent, CONNECTION_ID_HEADER};
use uuid::{Builder, Uuid};

use super::notify_playback;
use crate::voice::{Device, DownlinkMessage, MessageReassembly, Uplink};

pub(super) fn new_connection_id() -> Uuid {
    let mut bytes = [0_u8; 16];
    // SAFETY: ESP-IDF writes exactly the requested bytes into this buffer.
    unsafe { sys::esp_fill_random(bytes.as_mut_ptr().cast(), bytes.len()) };
    Builder::from_random_bytes(bytes).into_uuid()
}

struct Callback {
    device: Arc<Device>,
    connection: u64,
    correlation_id: Uuid,
    message: MessageReassembly,
}

pub struct Socket {
    handle: sys::esp_websocket_client_handle_t,
    _callback: Box<Callback>,
}

impl Socket {
    pub fn connect(
        url: &str,
        device: Arc<Device>,
        connection: u64,
        correlation_id: Uuid,
    ) -> Result<Self, EspError> {
        let url = CString::new(url)
            .map_err(|_| EspError::from_infallible::<{ sys::ESP_ERR_INVALID_ARG }>())?;
        let headers = CString::new(format!("{CONNECTION_ID_HEADER}: {correlation_id}\r\n"))
            .expect("WebSocket correlation header");
        let config = sys::esp_websocket_client_config_t {
            uri: url.as_ptr(),
            headers: headers.as_ptr(),
            disable_auto_reconnect: true,
            task_prio: 5,
            task_stack: 10_240,
            buffer_size: 4096,
            transport: sys::esp_websocket_transport_t_WEBSOCKET_TRANSPORT_OVER_TCP,
            pingpong_timeout_sec: 30,
            ping_interval_sec: 10,
            network_timeout_ms: 5_000,
            ..Default::default()
        };
        // The client copies the URI and headers on init. The callback allocation remains
        // stable and is freed only after destroy has joined the ESP task.
        let handle = unsafe { sys::esp_websocket_client_init(&config) };
        if handle.is_null() {
            return Err(EspError::from_infallible::<{ sys::ESP_FAIL }>());
        }
        let mut socket = Self {
            handle,
            _callback: Box::new(Callback {
                device,
                connection,
                correlation_id,
                message: MessageReassembly::default(),
            }),
        };
        sys::esp!(unsafe {
            sys::esp_websocket_register_events(
                handle,
                sys::esp_websocket_event_id_t_WEBSOCKET_EVENT_ANY,
                Some(event),
                (&mut *socket._callback as *mut Callback).cast(),
            )
        })?;
        sys::esp!(unsafe { sys::esp_websocket_client_start(handle) })?;
        Ok(socket)
    }

    pub fn send(&mut self, uplink: Uplink) -> bool {
        let timeout = TickType::new_millis(1_000).ticks();
        match uplink {
            Uplink::Text(text) => {
                let len = text.len() as i32;
                let sent = unsafe {
                    sys::esp_websocket_client_send_text(
                        self.handle,
                        text.as_ptr().cast(),
                        len,
                        timeout,
                    )
                };
                sent == len
            }
            Uplink::Binary(bytes) => {
                let len = bytes.len() as i32;
                let sent = unsafe {
                    sys::esp_websocket_client_send_bin(
                        self.handle,
                        bytes.as_ptr().cast(),
                        len,
                        timeout,
                    )
                };
                sent == len
            }
        }
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        unsafe { sys::esp_websocket_client_destroy(self.handle) };
    }
}

unsafe extern "C" fn event(
    context: *mut c_void,
    _base: sys::esp_event_base_t,
    id: i32,
    data: *mut c_void,
) {
    use sys::esp_websocket_event_id_t as EventId;
    // The ESP event task serializes callbacks for this client.
    let callback = unsafe { &mut *context.cast::<Callback>() };
    let connection = callback.connection;
    match id as EventId {
        sys::esp_websocket_event_id_t_WEBSOCKET_EVENT_CONNECTED => {
            if callback
                .device
                .update(|session, _| session.connected(connection))
            {
                log::info!("语音会话已连接 connection={}", callback.correlation_id);
            }
        }
        sys::esp_websocket_event_id_t_WEBSOCKET_EVENT_DISCONNECTED
        | sys::esp_websocket_event_id_t_WEBSOCKET_EVENT_CLOSED
        | sys::esp_websocket_event_id_t_WEBSOCKET_EVENT_ERROR
        | sys::esp_websocket_event_id_t_WEBSOCKET_EVENT_FINISH => disconnect(callback),
        sys::esp_websocket_event_id_t_WEBSOCKET_EVENT_DATA => {
            if let Some(data) = unsafe { data.cast::<sys::esp_websocket_event_data_t>().as_ref() } {
                if data.op_code == 8 {
                    disconnect(callback);
                } else if let Some(event) = receive(&mut callback.message, data) {
                    let wakes_playback = matches!(
                        event,
                        DownlinkMessage::Audio(_)
                            | DownlinkMessage::MalformedAudio { .. }
                            | DownlinkMessage::Control(VoiceEvent::SegmentEnd { .. })
                    );
                    if callback.device.update(|session, mute| {
                        session.receive(connection, event, Instant::now(), mute)
                    }) && wakes_playback
                    {
                        notify_playback();
                    }
                }
            }
        }
        _ => {}
    }
}

fn receive(
    message: &mut MessageReassembly,
    data: &sys::esp_websocket_event_data_t,
) -> Option<DownlinkMessage> {
    if data.op_code >= 8 {
        return None;
    }
    let (Ok(len), Ok(offset), Ok(frame_len)) = (
        usize::try_from(data.data_len),
        usize::try_from(data.payload_offset),
        usize::try_from(data.payload_len),
    ) else {
        message.reset();
        return None;
    };
    let bytes = if len == 0 {
        &[]
    } else if data.data_ptr.is_null() {
        message.reset();
        return None;
    } else {
        // SAFETY: The native event owns data_len bytes until this callback returns.
        unsafe { std::slice::from_raw_parts(data.data_ptr.cast::<u8>(), len) }
    };
    message.receive(data.op_code, data.fin, offset, frame_len, bytes)
}

fn disconnect(callback: &mut Callback) {
    callback.message.reset();
    if callback
        .device
        .update(|session, mute| session.disconnect(callback.connection, mute))
    {
        log::info!("语音会话断开 connection={}", callback.correlation_id);
    }
}
