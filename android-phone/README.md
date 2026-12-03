# Stremio Origin for Android phones

The phone app: the same C core and drawing as the TV app (`src/core`, `src/ui`), with its own screens and touch in
`src/phone`, packaged here for Android (SDL2 over GLES2, one APK per processor).

## Building
- `tools/phone/build-deps.sh arm64-v8a` and `armeabi-v7a`: SDL2 and curl (on mbedTLS) with the Android NDK.
- `tools/phone/build.sh arm64-v8a` and `armeabi-v7a`: the app's native part.
- `tools/phone/apk.sh debug` (or `release`): the APKs in `dist/`.

## Video playback: libVLC
Films play through **libVLC**, the playback engine of [VLC for Android](https://github.com/videolan/vlc-android)
by VideoLAN (`org.videolan.android:libvlc-all`), used unmodified under the GNU LGPL 2.1 or later. Its player
structure (a video surface under the app's own controls, the engine fitting and scaling the picture, the file's
own subtitles drawn by the engine) is the model for this app's player, and will be the same on Android TV.
Thanks to the VideoLAN team and contributors.

VLC opens regular streams directly. During the last three minutes of an
episode, Origin warms up to 8 MiB of the next episode when the selected
ranged HTTP source comes from the current add-on. VLC uses the disk cache
when it opens the same URL and the preload has completed. That cache reads
ahead by up to 128 MiB and reserves 2 GiB free. Downloads, torrents, playlists
and sources with custom headers use their existing playback paths.

On Home, Android also prepares the most recent eligible Continue Watching MKV.
It keeps the opening bytes, the seek index, and a window around the saved video
cluster in the private playback cache. If those reads finish before playback,
VLC opens the cached copy at the saved time and streams any uncached bytes
directly from the source. The cache expires after six minutes. Tapping before
the cache is ready starts the original playback path immediately.

For cold HTTPS MKV playback, the relay inspects the opening and can skip a
large attachment section in the video engine while Origin's separate subtitle
reader keeps using the original stream. The relay preserves byte offsets and
reuses the opening connection for ordinary range-readable MKVs. To compare
with direct playback, launch a debug build with the Boolean intent extra
`testColdStartup=false`.

## Trace VLC's upstream HTTP reads

[The native trace patch](patches/vlc-http-trace.patch) applies to VLC commit
`84177b2273abc5c4300234e6e18b55a4d2dd5a03`, the native revision pinned by
libVLC for Android 3.7.7. Apply it in the checkout used to build the AAR. Compile the HTTP
module with `-DDEBUG_HTTP_TRACE` and link Android's log library (`-llog`).
With the Android app's SDK and native libraries in place, run
`ORG_GRADLE_PROJECT_originTraceVlcAar=/absolute/path/to/libvlc-all.aar tools/phone/apk.sh debug`
from the repository root. Use an AAR with the Java/JNI API and ABI expected by
the app.

Capture `adb logcat -v epoch VlcHttpTrace:D '*:S'` during playback. Request
and response lines share an ID. Header latency includes any connection setup
and internal retry in VLC's connection manager. Byte summaries count body bytes
delivered by VLC's HTTP access module. They can exclude data buffered in a socket
or discarded below that layer. A seek line shows that the seek reached HTTP
access. Seeks handled by a higher buffering layer produce no HTTP seek line.
The trace logs numeric ranges and timing without printing network identifiers
or raw HTTP headers.
