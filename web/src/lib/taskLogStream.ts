const MAX_LOG_LINES = 5_000;
const MAX_LOG_CHARS = 1_000_000;

export class LogTail {
  private readonly lines: string[] = [];
  private start = 0;
  private size = 0;
  private characters = 0;
  truncated = false;

  append(line: string) {
    if (line.length >= MAX_LOG_CHARS) {
      line = line.slice(1 - MAX_LOG_CHARS);
      this.truncated = true;
    }

    while (this.size === MAX_LOG_LINES || this.characters + line.length + 1 > MAX_LOG_CHARS) {
      this.characters -= this.lines[this.start].length + 1;
      this.lines[this.start] = "";
      this.start = (this.start + 1) % MAX_LOG_LINES;
      this.size--;
      this.truncated = true;
    }

    this.lines[(this.start + this.size) % MAX_LOG_LINES] = line;
    this.size++;
    this.characters += line.length + 1;
  }

  text(): string {
    const end = this.start + this.size;
    const lines = this.lines.slice(this.start, Math.min(end, MAX_LOG_LINES));
    if (end > MAX_LOG_LINES) lines.push(...this.lines.slice(0, end - MAX_LOG_LINES));
    return lines.join("\n");
  }

  forEach(visit: (line: string) => void) {
    for (let index = 0; index < this.size; index++) {
      visit(this.lines[(this.start + index) % MAX_LOG_LINES]);
    }
  }

  clear() {
    this.lines.length = 0;
    this.start = 0;
    this.size = 0;
    this.characters = 0;
    this.truncated = false;
  }
}

export async function readTaskLogEvents(
  stream: ReadableStream<Uint8Array>,
  onData: (line: string) => void,
  onTruncated: () => void
) {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let pending = "";
  let event = "";
  const data = new LogTail();
  // Keep the raw SSE prefix and enough space for the retained log tail.
  const maxLineLength = MAX_LOG_CHARS + "data: ".length;

  function appendPart(part: string) {
    pending += part;
    if (pending.length > maxLineLength) {
      pending = pending.slice(0, 6) + pending.slice(-MAX_LOG_CHARS);
      onTruncated();
    }
  }

  function consumeLine(): boolean {
    const line = pending.endsWith("\r") ? pending.slice(0, -1) : pending;
    pending = "";
    if (!line) {
      if (event === "done") return true;
      if (!event || event === "message") {
        if (data.truncated) onTruncated();
        data.forEach(onData);
      }
      event = "";
      data.clear();
    } else if (line.startsWith("event:")) {
      event = line.slice(6).trimStart();
    } else if (line === "data" || line.startsWith("data:")) {
      const value = line.slice(5);
      data.append(value.startsWith(" ") ? value.slice(1) : value);
    }
    return false;
  }

  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return;
      const chunk = decoder.decode(value, { stream: true });
      let start = 0;
      for (let end = chunk.indexOf("\n"); end !== -1; end = chunk.indexOf("\n", start)) {
        appendPart(chunk.slice(start, end));
        if (consumeLine()) {
          await reader.cancel();
          return;
        }
        start = end + 1;
      }
      appendPart(chunk.slice(start));
    }
  } finally {
    reader.releaseLock();
  }
}
