mod mcp_receipts;
mod support;
mod voice_29;
mod voice_30;
mod voice_32;
mod voice_33;
mod voice_34;
mod voice_35;
mod voice_36;
mod voice_60;
mod voice_64;
mod voice_71;
mod voice_73;
mod voice_74;
mod voice_76;

// Use the firmware's host session in the loopback fixture without linking ESP-IDF.
#[path = "../../../firmware/src/audio/mod.rs"]
mod audio;
#[path = "../../../firmware/src/voice/mod.rs"]
mod voice;
#[path = "../../../firmware/src/wake.rs"]
mod wake;
