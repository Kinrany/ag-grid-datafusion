//! Minimal pure-Rust stub of the `zstd` crate used only by `pkg/demo` when compiling
//! DataFusion to `wasm32-unknown-unknown` without a C cross-compiler.
//!
//! DataFusion's `arrow-ipc` dependency enables `zstd`, which pulls in `zstd-sys` (C code).
//! Because the WASM demo uses in-memory Arrow `RecordBatch`es and never reads/writes
//! zstd-compressed Arrow IPC streams, these stubbed entrypoints simply return an
//! `Unsupported` I/O error if ever invoked at runtime.

use std::ops::RangeInclusive;

pub fn compression_level_range() -> RangeInclusive<i32> {
    1..=22
}

pub mod zstd_safe {
    pub fn compress_bound(src_size: usize) -> usize {
        src_size
    }

    pub fn get_frame_content_size(_src: &[u8]) -> Result<Option<u64>, ()> {
        Ok(None)
    }
}

pub mod bulk {
    use std::io;

    pub struct Compressor<'a>(std::marker::PhantomData<&'a ()>);

    impl<'a> Compressor<'a> {
        pub fn new(_level: i32) -> io::Result<Self> {
            Ok(Self(std::marker::PhantomData))
        }

        pub fn compress_to_buffer<C: ?Sized>(
            &mut self,
            _source: &[u8],
            _destination: &mut C,
        ) -> io::Result<usize> {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "zstd compression is disabled in the wasm32 demo build",
            ))
        }
    }

    pub struct Decompressor<'a>(std::marker::PhantomData<&'a ()>);

    impl<'a> Decompressor<'a> {
        pub fn new() -> io::Result<Self> {
            Ok(Self(std::marker::PhantomData))
        }

        pub fn decompress(&mut self, _source: &[u8], _capacity: usize) -> io::Result<Vec<u8>> {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "zstd decompression is disabled in the wasm32 demo build",
            ))
        }

        pub fn decompress_to_buffer<C: ?Sized>(
            &mut self,
            _source: &[u8],
            _destination: &mut C,
        ) -> io::Result<usize> {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "zstd decompression is disabled in the wasm32 demo build",
            ))
        }
    }
}

pub mod stream {
    pub mod read {
        use std::io::{self, Read};

        pub struct Decoder<R>(std::marker::PhantomData<R>);

        impl<R> Decoder<R> {
            pub fn with_buffer(_reader: R) -> io::Result<Self> {
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "zstd streaming decompression is disabled in the wasm32 demo build",
                ))
            }
        }

        impl<R> Read for Decoder<R> {
            fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "zstd streaming decompression is disabled in the wasm32 demo build",
                ))
            }
        }
    }
}
