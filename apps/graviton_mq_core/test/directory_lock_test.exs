defmodule GravitonMQ.Core.DirectoryLockTest do
  use ExUnit.Case, async: false

  alias GravitonMQ.Core.DirectoryLock

  @moduletag :tmp_dir
  if :os.type() != {:unix, :linux}, do: @moduletag(skip: "Linux directory locks")

  setup do
    previous = System.get_env("GRAVITON_MQ_LINUX_LOCK")

    on_exit(fn ->
      if previous,
        do: System.put_env("GRAVITON_MQ_LINUX_LOCK", previous),
        else: System.delete_env("GRAVITON_MQ_LINUX_LOCK")
    end)

    System.put_env("GRAVITON_MQ_LINUX_LOCK", "flock")
    :ok
  end

  test "only the owner can release, and copied handles cannot keep a dead owner locked", %{
    tmp_dir: path
  } do
    parent = self()

    {pid, monitor} =
      spawn_monitor(fn ->
        {:ok, lock} = DirectoryLock.acquire(path)
        send(parent, {:locked, lock})
        Process.sleep(:infinity)
      end)

    assert_receive {:locked, copy}, 5_000
    assert {:error, :not_owner} = DirectoryLock.close(copy)
    assert {:error, :locked} = DirectoryLock.acquire(path)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^pid, :killed}
    assert {:ok, lock} = DirectoryLock.acquire(path)
    assert {:error, :not_owner} = DirectoryLock.close(copy)
    assert {:error, :locked} = DirectoryLock.acquire(path)
    assert :ok = DirectoryLock.close(lock)
  end

  test "collecting a dropped handle does not unlock a live owner's directory", %{tmp_dir: path} do
    assert {:ok, _} = DirectoryLock.acquire(path)
    :erlang.garbage_collect()
    assert {:error, :locked} = DirectoryLock.acquire(path)
  end

  test "a stale handle cannot unlock its successor", %{tmp_dir: path} do
    assert {:ok, first} = DirectoryLock.acquire(path)
    assert :ok = DirectoryLock.close(first)
    assert {:ok, second} = DirectoryLock.acquire(path)
    assert :ok = DirectoryLock.close(first)
    assert {:error, :locked} = DirectoryLock.acquire(path)
    assert :ok = DirectoryLock.close(second)
  end

  test "bad paths, non-directories and an unknown profile fail closed", %{tmp_dir: path} do
    file = Path.join(path, "regular")
    File.write!(file, "")
    assert {:error, {:errno, 20}} = DirectoryLock.acquire(file)
    assert {:error, {:errno, 2}} = DirectoryLock.acquire(Path.join(path, "missing"))
    assert {:error, :einval} = DirectoryLock.acquire(path <> <<0>>)
    assert {:error, :einval} = DirectoryLock.acquire(String.duplicate("x", 4096))
    System.put_env("GRAVITON_MQ_LINUX_LOCK", "unknown")
    assert {:error, :invalid_linux_lock_mode} = DirectoryLock.acquire(path)
    assert ["regular"] = File.ls!(path)
  end
end
