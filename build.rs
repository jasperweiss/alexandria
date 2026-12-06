use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=web/src");
    println!("cargo:rerun-if-changed=web/index.html");
    println!("cargo:rerun-if-changed=web/package.json");
    println!("cargo:rerun-if-changed=web/pnpm-lock.yaml");
    println!("cargo:rerun-if-changed=web/vite.config.ts");
    println!("cargo:rerun-if-changed=web/tsconfig.json");
    println!("cargo:rerun-if-changed=web/.node-version");
    println!("cargo:rerun-if-changed=web/pnpm-workspace.yaml");
    println!("cargo:rerun-if-changed=build-web.sh");

    let status = Command::new("bash")
        .arg("build-web.sh")
        .status()
        .expect("run build-web.sh");
    if !status.success() {
        panic!("web UI build failed (see build-web.sh output above)");
    }
}
