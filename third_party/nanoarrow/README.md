# Vendored nanoarrow

Amalgamated (single header + single source) build of
[apache/arrow-nanoarrow](https://github.com/apache/arrow-nanoarrow), release
**apache-arrow-nanoarrow-0.9.0** (tarball sha512
`2fbdfe3274da9dcba5e3215ba0a7ff66da9f65395d1800841f0dc9a6bbc00b8cc224f900bcb946c91969b3c6e79d132ad5077c9a537f861502c4763dbffb33b8`).

Generated from the release tarball with the project's own bundler:

    cmake <nanoarrow-src> -DNANOARROW_BUNDLE=ON -DNANOARROW_NAMESPACE=GribToArrowNanoarrow
    # -> bundled/include/nanoarrow/nanoarrow.h and bundled/src/nanoarrow.c

The only deviation from the stock bundle is the symbol namespace prefix
`GribToArrowNanoarrow`, so the symbols can never clash with another nanoarrow in the same process.

Licensed under Apache-2.0 (see LICENSE.txt and NOTICE.txt). Do not edit these files by hand;
to upgrade, repeat the steps above with a newer release and update this file.
