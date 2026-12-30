defmodule GravitonMQ.Storage.WALFaultTest do
  use ExUnit.Case, async: true
  @moduletag :capture_log

  alias GravitonMQ.Core.CommitRef
  alias GravitonMQ.Storage.WAL

  setup do
    Process.flag(:trap_exit, true)

    parent =
      Path.join(System.tmp_dir!(), "graviton-wal-fault-#{System.unique_integer([:positive])}")

    File.mkdir_p!(parent)
    table = :ets.new(:wal_faults, [:public])
    on_exit(fn -> File.rm_rf!(parent) end)

    fault = fn stage, _ ->
      case :ets.take(table, stage) do
        [{^stage, result}] -> result
        [] -> :ok
      end
    end

    {:ok, path: Path.join(parent, "log"), table: table, fault: fault}
  end

  test "reopen establishes a fresh real synchronization before exposing a recovered boundary", %{
    path: path
  } do
    assert {:ok, wal} = open(path)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "data"}])
    assert {:ok, ^ref} = WAL.sync(wal, ref)
    assert :ok = WAL.close(wal)

    fault = fn
      :wal_sync, _ -> {:error, :injected_sync_failure}
      _, _ -> :ok
    end

    assert {:error, {:io, :wal_sync, :injected_sync_failure}} = open(path, fault_injector: fault)
    assert {:ok, wal} = open(path)
    assert {:ok, ^ref} = WAL.durable_through(wal)
    assert :ok = WAL.close(wal)
  end

  for stage <- [
        :wal_sync,
        :checkpoint_write,
        :checkpoint_sync,
        :checkpoint_rename,
        :directory_sync
      ] do
    test "#{stage} failure is explicit and poisons all durability/mutation operations", %{
      path: path,
      table: table,
      fault: fault
    } do
      assert {:ok, wal} = open(path, fault_injector: fault)
      assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "saved"}])
      :ets.insert(table, {unquote(stage), {:error, :injected_eio}})
      assert {:error, {:io, unquote(stage), :injected_eio} = failure} = WAL.sync(wal, ref)
      assert {:error, {:poisoned, ^failure}} = WAL.durable_through(wal)
      assert {:error, {:poisoned, ^failure}} = WAL.sync(wal, ref)
      assert {:error, {:poisoned, ^failure}} = WAL.append_records(wal, [{"snapshot/v1", "next"}])
      assert :ok = WAL.close(wal)
      assert {:ok, recovered} = open(path)
      assert {:ok, ^ref} = WAL.durable_through(recovered)
      assert {:ok, ["saved"]} = records(recovered)
      assert :ok = WAL.close(recovered)
    end
  end

  test "unknown post-sync result never becomes a successful ACK", %{
    path: path,
    table: table,
    fault: fault
  } do
    assert {:ok, wal} = open(path, fault_injector: fault)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "possibly-durable"}])
    :ets.insert(table, {:wal_sync, {:unknown, :lost_completion}})

    assert {:error, {:unknown_outcome, :wal_sync, :lost_completion} = failure} =
             WAL.sync(wal, ref)

    assert {:error, {:poisoned, ^failure}} = WAL.durable_through(wal)
    assert :ok = WAL.close(wal)
    assert {:ok, recovered} = open(path)
    assert {:ok, ^ref} = WAL.durable_through(recovered)
    assert {:ok, ["possibly-durable"]} = records(recovered)
    assert :ok = WAL.close(recovered)
  end

  test "a partial unsynchronized record is truncated without losing the durable prefix", %{
    path: path,
    table: table,
    fault: fault
  } do
    assert {:ok, wal} = open(path, fault_injector: fault)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "durable"}])
    assert {:ok, ^ref} = WAL.sync(wal, ref)
    size = File.stat!(Path.join(path, "events.wal")).size
    :ets.insert(table, {:append_write, {:partial, 23}})

    assert {:error, {:io, :append_write, :partial_write} = reason} =
             WAL.append_records(wal, [{"snapshot/v1", "incomplete"}])

    assert {:error, {:poisoned, ^reason}} = WAL.durable_through(wal)
    assert File.stat!(Path.join(path, "events.wal")).size == size + 23
    assert :ok = WAL.close(wal)
    assert {:ok, recovered} = open(path)
    assert File.stat!(Path.join(path, "events.wal")).size == size
    assert {:ok, ^ref} = WAL.durable_through(recovered)
    assert {:ok, ["durable"]} = records(recovered)

    assert {:ok, %CommitRef{position: 2}} =
             WAL.append_records(recovered, [{"snapshot/v1", "replacement"}])

    assert :ok = WAL.close(recovered)
  end

  test "append hooks see the completed prefix before a later record fails in the same call",
       %{path: path} do
    file = Path.join(path, "events.wal")
    parent = self()
    observer = fn event, data, meta -> send(parent, {event, data, meta}) end

    fault = fn
      :append_write, %{offset: offset, bytes: size} ->
        send(parent, {:prefix, offset, File.stat!(file).size, size})
        if offset == 12 + byte_size("opaque/test") + 3 * 28, do: {:partial, 7}, else: :ok

      _, _ ->
        :ok
    end

    assert {:ok, wal} = open(path, fault_injector: fault, on_event: observer)
    assert {:ok, _} = WAL.commit_records(wal, [{"t", "a"}, {"t", "b"}])
    assert_receive {:append, %{write_calls: 2, records: 2}, %{status: :ok}}

    assert {:error, {:io, :append_write, :partial_write} = reason} =
             WAL.commit_records(wal, [{"t", "c"}, {"t", "d"}, {"t", "e"}])

    assert_receive {:append, %{records: 3}, %{status: :error}}

    for i <- 0..3 do
      offset = 12 + byte_size("opaque/test") + i * 28
      assert_receive {:prefix, ^offset, ^offset, 28}
    end

    refute_receive {:prefix, _, _, _}, 0
    assert {:error, {:poisoned, ^reason}} = WAL.durable_through(wal)
    assert :ok = WAL.close(wal)
    assert {:ok, reopened} = open(path)
    assert {:ok, ["a", "b", "c"]} = records(reopened)
    assert :ok = WAL.close(reopened)
  end

  test "a fully written record with failed completion may survive as unknown outcome", %{
    path: path,
    table: table,
    fault: fault
  } do
    assert {:ok, wal} = open(path, fault_injector: fault)
    :ets.insert(table, {:append_write, {:partial, 1_000_000}})

    assert {:error, {:io, :append_write, :partial_write}} =
             WAL.append_records(wal, [{"snapshot/v1", "survives"}])

    assert :ok = WAL.close(wal)
    assert {:ok, recovered} = open(path)
    assert {:ok, %CommitRef{position: 1}} = WAL.durable_through(recovered)
    assert {:ok, ["survives"]} = records(recovered)
    assert :ok = WAL.close(recovered)
  end

  test "durable-prefix truncation is rejected and never repaired", %{path: path} do
    assert {:ok, wal} = open(path)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "confirmed"}])
    assert {:ok, ^ref} = WAL.sync(wal, ref)
    assert :ok = WAL.close(wal)
    filename = Path.join(path, "events.wal")
    bytes = File.read!(filename)
    truncated = binary_part(bytes, 0, byte_size(bytes) - 1)
    File.write!(filename, truncated)
    assert {:error, :durable_prefix_or_log_limit} = open(path)
    assert File.read!(filename) == truncated
  end

  test "complete payload corruption of a durable record is rejected", %{path: path} do
    assert {:ok, wal} = open(path)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "confirmed"}])
    assert {:ok, ^ref} = WAL.sync(wal, ref)
    assert :ok = WAL.close(wal)
    filename = Path.join(path, "events.wal")
    bytes = File.read!(filename)
    size = byte_size(bytes) - 1
    <<head::binary-size(size), final>> = bytes
    corrupt = <<head::binary, Bitwise.bxor(final, 1)>>
    File.write!(filename, corrupt)
    assert {:error, :record_checksum_or_payload} = open(path)
    assert File.read!(filename) == corrupt
  end

  for {name, corrupt_at} <- [
        {"payload checksum", :last},
        {"record magic", :magic},
        {"record header checksum", :length}
      ] do
    test "an invalid #{name} beyond the durable boundary is truncated", %{path: path} do
      assert {:ok, wal} = open(path)
      assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "confirmed"}])
      assert {:ok, ^ref} = WAL.sync(wal, ref)
      filename = Path.join(path, "events.wal")
      durable_size = File.stat!(filename).size

      assert {:ok, %CommitRef{position: 3}} =
               WAL.append_records(wal, [{"snapshot/v1", "unconfirmed"}, {"snapshot/v1", "tail"}])

      assert :ok = WAL.close(wal)
      bytes = File.read!(filename)

      offset =
        case unquote(corrupt_at) do
          :last -> byte_size(bytes) - 1
          :magic -> durable_size
          :length -> durable_size + 4
        end

      <<head::binary-size(offset), octet, tail::binary>> = bytes
      File.write!(filename, <<head::binary, Bitwise.bxor(octet, 1), tail::binary>>)
      assert {:ok, recovered} = open(path)
      expected = if unquote(corrupt_at) == :last, do: 2, else: 1
      assert {:ok, %CommitRef{position: ^expected}} = WAL.durable_through(recovered)

      expected_records =
        if unquote(corrupt_at) == :last,
          do: ["confirmed", "unconfirmed"],
          else: ["confirmed"]

      assert {:ok, ^expected_records} = records(recovered)
      assert :ok = WAL.close(recovered)
      assert {:ok, recovered} = open(path)
      assert {:ok, ^expected_records} = records(recovered)
      assert :ok = WAL.close(recovered)
    end
  end

  test "header length corruption cannot masquerade as an incomplete tail", %{path: path} do
    assert {:ok, wal} = open(path)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "confirmed"}])
    assert {:ok, ^ref} = WAL.sync(wal, ref)
    assert :ok = WAL.close(wal)
    filename = Path.join(path, "events.wal")
    bytes = File.read!(filename)
    header_size = 12 + byte_size("opaque/test")
    prefix_size = header_size + 4
    <<prefix::binary-size(prefix_size), _length::32, tail::binary>> = bytes
    corrupt = <<prefix::binary, 500_000::32, tail::binary>>
    File.write!(filename, corrupt)
    assert {:error, :record_header_checksum} = open(path)
    assert File.read!(filename) == corrupt
  end

  for {stage, injected} <- [
        {:header_write, {:partial, 5}},
        {:header_write, {:error, :injected_eio}},
        {:wal_sync, {:error, :injected_eio}},
        {:checkpoint_write, {:error, :injected_eio}},
        {:checkpoint_rename, {:error, :injected_eio}}
      ] do
    test "an initialization interrupted at #{stage} #{inspect(injected)} before any checkpoint is reinitialized",
         %{
           path: path,
           table: table,
           fault: fault
         } do
      :ets.insert(table, {unquote(stage), unquote(Macro.escape(injected))})
      assert {:error, _} = open(path, fault_injector: fault)
      refute File.exists?(Path.join(path, "durable.checkpoint"))
      assert {:ok, wal} = open(path)
      assert {:ok, :none} = WAL.durable_through(wal)
      assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "first"}])
      assert {:ok, ^ref} = WAL.sync(wal, ref)
      assert :ok = WAL.close(wal)
      assert {:ok, wal} = open(path)
      assert {:ok, ["first"]} = records(wal)
      assert :ok = WAL.close(wal)
    end
  end

  test "a missing checkpoint with only a header prefix of this stream is reinitialized", %{
    path: path
  } do
    header = <<"GMWL", 1, 1, byte_size("opaque/test")::16, "opaque/test">>
    header = <<header::binary, :erlang.crc32(header)::32>>

    for size <- [1, 7, 8, byte_size(header) - 1, byte_size(header)] do
      File.rm_rf!(path)
      File.mkdir_p!(path)
      File.write!(Path.join(path, "events.wal"), binary_part(header, 0, size))
      assert {:ok, wal} = open(path)
      assert {:ok, :none} = WAL.durable_through(wal)
      assert File.read!(Path.join(path, "events.wal")) == header
      assert :ok = WAL.close(wal)
    end
  end

  test "a missing checkpoint never discards data beyond a header", %{path: path} do
    assert {:ok, wal} = open(path)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "confirmed"}])
    assert {:ok, ^ref} = WAL.sync(wal, ref)
    assert :ok = WAL.close(wal)
    File.rm!(Path.join(path, "durable.checkpoint"))
    filename = Path.join(path, "events.wal")
    bytes = File.read!(filename)
    assert {:error, :checkpoint_corrupt} = open(path)
    assert File.read!(filename) == bytes

    # A foreign header prefix is not provably ours and is not reinitialized.
    File.write!(filename, "GMWXGMWX")
    assert {:error, :wal_header} = open(path)
    assert File.read!(filename) == "GMWXGMWX"
  end

  test "checkpoint corruption is explicit", %{path: path} do
    assert {:ok, wal} = open(path)
    assert :ok = WAL.close(wal)
    File.write!(Path.join(path, "durable.checkpoint"), <<0, 1, 2>>)
    assert {:error, :checkpoint_corrupt} = open(path)
  end

  test "streaming early halt does not read the next corrupted record", %{path: path} do
    assert {:ok, wal} = open(path)

    assert {:ok, _} =
             WAL.append_records(wal, [{"snapshot/v1", "first"}, {"snapshot/v1", "second"}])

    filename = Path.join(path, "events.wal")
    {:ok, fd} = :file.open(String.to_charlist(filename), [:raw, :binary, :read, :write])
    size = File.stat!(filename).size
    :ok = :file.pwrite(fd, size - 1, <<0>>)
    :ok = :file.close(fd)

    assert {:ok, ["first"]} =
             WAL.fold_records(wal, :origin, [], fn _, _, bytes, _ -> {:halt, [bytes]} end)

    assert {:error, :record_checksum_or_payload} = records(wal)
    assert :ok = WAL.close(wal)
  end

  test "limits reject an entire batch before writing its first record", %{path: path} do
    assert {:ok, wal} = open(path, max_record_bytes: 128, max_log_bytes: 128)

    assert {:error, :log_limit} =
             WAL.append_records(wal, [
               {"type", :binary.copy("x", 60)},
               {"type", :binary.copy("x", 60)}
             ])

    assert {:ok, []} = records(wal)
    assert {:ok, %CommitRef{position: 1}} = WAL.append_records(wal, [{"type", "fits"}])
    assert :ok = WAL.close(wal)
  end

  test "a completely truncated WAL cannot be mistaken for a brand-new stream", %{path: path} do
    assert {:ok, wal} = open(path)
    assert {:ok, ref} = WAL.append_records(wal, [{"snapshot/v1", "confirmed"}])
    assert {:ok, ^ref} = WAL.sync(wal, ref)
    assert :ok = WAL.close(wal)
    checkpoint = File.read!(Path.join(path, "durable.checkpoint"))
    File.write!(Path.join(path, "events.wal"), <<>>)
    assert {:error, :durable_prefix_truncated} = open(path)
    assert File.read!(Path.join(path, "durable.checkpoint")) == checkpoint
  end

  defp open(path, options \\ []) do
    result = WAL.start_link([path: path, stream_id: "opaque/test", mode: :opaque] ++ options)

    case result do
      {:ok, owner} -> on_exit(fn -> if Process.alive?(owner), do: WAL.close(owner) end)
      _ -> :ok
    end

    result
  end

  defp records(wal),
    do: WAL.fold_records(wal, :origin, [], fn _, _, bytes, acc -> {:cont, acc ++ [bytes]} end)
end
