# Vendored H3

The C core of [uber/h3](https://github.com/uber/h3), release **v4.6.0** (Apache-2.0, plain C99): the sources of
`src/h3lib/lib` in `lib/`, the headers of `src/h3lib/include` in `include/`, plus `LICENSE` and `NOTICE`.

The only generated file is `include/h3api.h`, which is `h3api.h.in` with the version placeholders
(`@H3_VERSION_MAJOR@` and so on) replaced by 4, 6 and 0, as H3's own CMake does. Nothing else was changed.

CMakeLists.txt compiles the sources into the `_core` extension with `H3_PREFIX=gta_h3_`, so that its symbols can never
clash with another copy of H3 (for example the one of h3-py) in the same process. The optional `H3_HAVE_VLA` /
`H3_HAVE_ALLOCA` features are left off, so the code builds with MSVC.

To upgrade, repeat the copy with a newer release and update this file.
