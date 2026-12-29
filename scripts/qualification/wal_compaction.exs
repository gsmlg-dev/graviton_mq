# From each build run `mix run --no-start /absolute/path/to/wal_compaction.exs`.
# Use the same Linux host, TMPDIR filesystem and directory lock mode for both.
# The WAL :compact event includes sync barriers and excludes size validation.
# Count generation writes (including the header) in a separate untimed run.
defmodule GravitonMQ.Qualification.WALCompaction do
  alias GravitonMQ.Storage.WAL

  @profiles [{130, 128}, {4096, 128}, {16, 262_144}, {1, 128}]

  def run do
    parent = Path.expand(System.get_env("TMPDIR") || System.tmp_dir!())
    root = Path.join(parent, "graviton-compact-" <> Base.encode16(:crypto.strong_rand_bytes(16)))
    File.mkdir!(root)

    try do
      File.chmod!(root, 0o700)
      IO.puts("records,payload_bytes,compact_writes,samples,p50_us,p95_us")

      for {count, bytes} <- @profiles do
        items = List.duplicate({"snap", :binary.copy("x", bytes)}, count)
        writes = count_writes(Path.join(root, "#{count}-writes"), items)

        samples =
          1..4
          |> Enum.flat_map(&sample(Path.join(root, "#{count}-#{&1}"), items))
          |> Enum.sort()

        IO.puts(
          Enum.join(
            [
              count,
              bytes,
              writes,
              length(samples),
              percentile(samples, 50),
              percentile(samples, 95)
            ],
            ","
          )
        )
      end
    after
      File.rm_rf!(root)
    end
  end

  defp count_writes(path, items) do
    count = :counters.new(1, [])

    trace = fn
      :compact_write, _ -> :counters.add(count, 1, 1)
      _, _ -> :ok
    end

    with_wal(path, [fault_injector: trace], fn wal ->
      {:ok, _} = WAL.compact_records(wal, items)
      :counters.get(count, 1)
    end)
  end

  defp sample(path, items) do
    parent = self()

    observe = fn
      :compact, %{duration: duration}, %{status: :ok} -> send(parent, {:compact, duration})
      _, _, _ -> :ok
    end

    with_wal(path, [on_event: observe], fn wal ->
      durations =
        for _ <- 1..10 do
          {:ok, _} = WAL.compact_records(wal, items)

          receive do
            {:compact, duration} -> System.convert_time_unit(duration, :native, :microsecond)
          after
            1_000 -> raise "missing compact measurement"
          end
        end

      Enum.drop(durations, 2)
    end)
  end

  defp with_wal(path, opts, fun) do
    {:ok, wal} = WAL.start_link([path: path, stream_id: "opaque/compact", mode: :opaque] ++ opts)

    try do
      fun.(wal)
    after
      :ok = WAL.close(wal)
    end
  end

  defp percentile(values, percent),
    do: Enum.at(values, div(length(values) * percent + 99, 100) - 1)
end

GravitonMQ.Qualification.WALCompaction.run()
