export function attachmentMediaKind(type: string) {
  if (/^image\/(png|jpeg|gif|webp|avif)$/i.test(type)) return "image";
  if (/^audio\/(mpeg|mp4|aac|ogg|opus|webm|wav|x-wav|flac|x-m4a)$/i.test(type))
    return "audio";
  if (/^video\/(mp4|webm|ogg|quicktime)$/i.test(type)) return "video";
}

export function videoProvider(input: string) {
  let u: URL;
  try {
    u = new URL(input);
  } catch {
    return;
  }
  if (u.protocol !== "https:" || u.username || u.password || u.port) return;
  let id: string | null | undefined;
  if (u.hostname === "youtu.be") id = /^\/([^/]+)\/?$/.exec(u.pathname)?.[1];
  if (
    [
      "youtube.com",
      "www.youtube.com",
      "m.youtube.com",
      "www.youtube-nocookie.com",
    ].includes(u.hostname)
  ) {
    id =
      u.pathname === "/watch"
        ? u.searchParams.get("v")
        : /^\/(?:shorts|embed|live)\/([^/]+)\/?$/.exec(u.pathname)?.[1];
  }
  if (id && /^[a-zA-Z0-9_-]{11}$/.test(id))
    return {
      name: "YouTube",
      src: "https://www.youtube-nocookie.com/embed/" + id + "?playsinline=1",
    };
  if (!["vimeo.com", "www.vimeo.com", "player.vimeo.com"].includes(u.hostname))
    return;
  const match = /^\/(?:video\/)?([1-9]\d{0,11})(?:\/([0-9a-f]{10}))?\/?$/.exec(
    u.pathname,
  );
  if (!match) return;
  const hash = match[2] ?? u.searchParams.get("h");
  if (hash !== null && !/^[0-9a-f]{10}$/.test(hash)) return;
  return {
    name: "Vimeo",
    src:
      "https://player.vimeo.com/video/" +
      match[1] +
      "?dnt=1" +
      (hash ? "&h=" + hash : ""),
  };
}

// Remote links use the browser's image/media decoders only. Never open a
// document or arbitrary frame as embedded media, or target a local service.
export function publicMediaUrl(value: string) {
  let u: URL;
  try {
    u = new URL(value);
  } catch {
    return;
  }
  const host = u.hostname.replace(/\.$/, "");
  if (
    u.protocol !== "https:" ||
    u.username ||
    u.password ||
    u.port ||
    !host.includes(".") ||
    /^\d+[.\d]*$/.test(host) ||
    /(?:^|\.)(?:localhost|local|internal|onion|invalid|test)$/i.test(host) ||
    u.origin === globalThis.location?.origin
  )
    return;
  return u;
}

export function linkedMediaKind(value: string, imageHint = false) {
  const u = publicMediaUrl(value);
  if (!u) return;
  const host = u.hostname.replace(/\.$/, "");
  // Picsum's size routes serve images through a redirect. Recognize them
  // before making a request so a random image is fetched only for display.
  if (
    host === "picsum.photos" &&
    /^\/(?:(?:id\/\d+|seed\/[^/]+)\/)?[1-9]\d*(?:\/[1-9]\d*)?\/?$/.test(u.pathname)
  )
    return "image";
  const ext = /\.([a-z0-9]+)$/i.exec(u.pathname)?.[1]?.toLowerCase();
  if (
    ext &&
    ["mp3", "m4a", "aac", "ogg", "oga", "opus", "wav", "flac", "weba"].includes(
      ext,
    )
  )
    return "audio";
  if (ext && ["mp4", "m4v", "webm", "ogv", "mov"].includes(ext)) return "video";
  if (ext && ["png", "jpg", "jpeg", "gif", "webp", "avif"].includes(ext))
    return "image";
  if (
    imageHint &&
    !videoProvider(value) &&
    !["svg", "html", "htm", "pdf"].includes(ext ?? "")
  )
    return "image";
}
