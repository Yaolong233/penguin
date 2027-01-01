#[cfg(target_os = "macos")]
fn access(action: i32, id: &str, buf: &mut [u8]) -> Result<usize, String> {
    extern "C" {
        fn penguin_profile(action: i32, account: *const u8, bytes: *mut u8, length: usize) -> i32;
    }
    let account = super::account(id)?;
    // The Objective-C boundary copies the 36-byte account and checks buffer capacity.
    let status = unsafe { penguin_profile(action, account.as_ptr(), buf.as_mut_ptr(), buf.len()) };
    if status == -60006 || status == -128 {
        return Err("钥匙串授权已取消。可以不保存，直接应用本次配置。".into());
    }
    if status < 0 {
        return Err(format!(
            "无法访问系统钥匙串（{}），请检查授权或重新配置。",
            status
        ));
    }
    Ok(status as usize)
}

#[cfg(not(target_os = "macos"))]
fn access(_: i32, _: &str, _: &mut [u8]) -> Result<usize, String> {
    Err("本平台暂不支持钥匙串".into())
}

pub fn read(id: &str) -> Result<Vec<u8>, String> {
    let mut buf = vec![0; 16384];
    let size = access(0, id, &mut buf)?;
    buf.truncate(size);
    Ok(buf)
}
pub fn save(id: &str, data: &[u8]) -> Result<(), String> {
    access(1, id, &mut data.to_vec()).map(|_| ())
}
pub fn remove(id: &str) -> Result<(), String> {
    access(2, id, &mut []).map(|_| ())
}
