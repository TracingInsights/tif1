#!/bin/bash
# Install the Blood compiler and a Clang for it on the instabox sandbox, all inside $R/blood.
#
#   python3 tools/perf/box_run.py --id BLOOD --check --timeout 500 -- 'bash tools/perf/blood/setup_box.sh'
#
# Never run it on the laptop. The archive is pinned by its SHA-256 and is unpacked by hand: the
# project's installer is not run. Clang comes from conda-forge into a prefix of its own (no apt, no root).
# `. $R/blood/env.sh` afterwards. Remove everything with `rm -rf $R/blood`.
set -eu
B=$R/blood
VER=0.0.23
SHA=22bc7b4896607dfc0d69dab91db54416b94367b81646e77d12054f682866ec9a
mkdir -p "$B/tmp" "$B/home" "$B/dl"
export HOME=$B/home TMPDIR=$B/tmp
if [ ! -x "$B/tool/blood" ]; then
    cd "$B/dl"
    curl -fsSL -o b.tgz "https://github.com/anomalyco/blood/releases/download/v$VER/blood-$VER-linux-x86_64.tar.gz"
    echo "$SHA  b.tgz" | sha256sum -c -
    if tar -tzf b.tgz | grep -qE '^/|(^|/)\.\.(/|$)'; then echo "unsafe member"; exit 1; fi
    mkdir -p "$B/tool"
    tar -xzf b.tgz -C "$B/tool" --no-same-owner
    rm b.tgz
fi
if [ ! -x "$B/llvm/bin/clang" ]; then
    cd "$B/dl"
    curl -fsSL -o mm.tbz https://micro.mamba.pm/api/micromamba/linux-64/latest
    tar -xjf mm.tbz bin/micromamba
    MAMBA_ROOT_PREFIX=$B/mamba ./bin/micromamba create -y -q -p "$B/llvm" --override-channels -c conda-forge clang=21 lld=21
    rm -rf "$B/mamba" "$B/dl"
fi
# 600 MB that a build never reads: locales and the sanitizer libraries.
rm -rf "$B/llvm/x86_64-conda-linux-gnu/sysroot/lib64/locale"
rm -f "$B"/llvm/lib/clang/21/lib/linux/libclang_rt.{asan,msan,tsan,hwasan,fuzzer,memprof,dfsan,rtsan}* "$B"/llvm/lib/libclang_rt.asan*
# conda's Clang links against conda's sysroot by default: use the sandbox's own glibc.
mkdir -p "$B/bin"
printf '#!/bin/sh\nexec %s/llvm/bin/clang --no-default-config --target=x86_64-linux-gnu --sysroot=/ "$@"\n' "$B" > "$B/bin/clang"
chmod +x "$B/bin/clang"
cat > "$B/env.sh" <<EOF
export HOME=$B/home TMPDIR=$B/tmp BLOOD_CC=$B/bin/clang
export PATH=$B/tool:$B/bin:$B/llvm/bin:\$PATH
EOF
. "$B/env.sh"
blood --version
clang --version | head -1
du -sh "$B"/* | sort -h
df -h "$R" | tail -1
