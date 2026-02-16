use deno_core::{extension, op2, ToJsBuffer};
use image::ImageEncoder as _;

#[op2]
#[serde]
pub fn op_generate_png(
    #[string] pixels: &str,
    #[smi] width: u32,
    #[smi] height: u32,
) -> Result<ToJsBuffer, deno_error::JsErrorBox> {
    let pixel_bytes = pixels.as_bytes();
    let img = image::GrayImage::from_fn(width, height, |x, y| {
        let idx = (y * width + x) as usize;
        let on = pixel_bytes.get(idx) == Some(&b'1');
        image::Luma([if on { 0u8 } else { 255 }])
    });
    let mut buf = Vec::new();
    let encoder = image::codecs::png::PngEncoder::new(&mut buf);
    encoder
        .write_image(&img, width, height, image::ExtendedColorType::L8)
        .map_err(|e| deno_error::JsErrorBox::generic(e.to_string()))?;
    Ok(ToJsBuffer::from(buf))
}

extension!(image_ops, ops = [op_generate_png]);
