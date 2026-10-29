use std::path::Path;

fn main() {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 2 || args[0] != "delete" {
        eprintln!("usage: voice-samples delete EXPERIMENT_DIRECTORY (stop sampling first)");
        std::process::exit(2);
    }
    if let Err(error) = server::voice_samples::delete(Path::new(&args[1])) {
        eprintln!("experiment deletion failed: {error}");
        std::process::exit(1);
    }
    println!("Experiment directory and all contained materials deleted.");
}
