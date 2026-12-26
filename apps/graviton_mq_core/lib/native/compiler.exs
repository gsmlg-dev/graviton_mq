defmodule Mix.Tasks.Compile.GravitonDirectoryLock do
  @moduledoc false
  use Mix.Task.Compiler
  @recursive true

  @source Path.join(__DIR__, "directory_lock.c")

  @impl true
  def run(args) do
    compiler = System.find_executable(System.get_env("CC", "cc"))

    include =
      System.get_env("ERTS_INCLUDE_DIR", Path.join(to_string(:code.root_dir()), "usr/include"))

    header = Path.join(include, "erl_nif.h")

    cond do
      :os.type() != {:unix, :linux} ->
        {:noop, []}

      is_nil(compiler) or not File.regular?(header) ->
        clean()

        Mix.shell().info(
          "Skipping Linux directory lock (missing CC or erl_nif.h). Durable opens will fail."
        )

        {:noop, []}

      true ->
        # Hex normalizes archive mtimes. Compare content so dependency
        # upgrades cannot silently reuse an older shared library.
        fingerprint =
          :erlang.md5([
            File.read!(@source),
            File.read!(__ENV__.file),
            File.read!(header),
            compiler,
            :erlang.system_info(:system_architecture)
          ])

        if "--force" in args or not File.regular?(target()) or
             File.read(manifest()) != {:ok, fingerprint} do
          build(compiler, include)
          File.mkdir_p!(Mix.Project.manifest_path())
          File.write!(manifest(), fingerprint)
          {:ok, []}
        else
          {:noop, []}
        end
    end
  end

  @impl true
  def manifests, do: [manifest()]

  @impl true
  def clean do
    File.rm(manifest())
    File.rm(target())
    :ok
  end

  defp manifest, do: Path.join(Mix.Project.manifest_path(), "compile.graviton_directory_lock")
  defp target, do: Path.join(Mix.Project.app_path(), "priv/graviton_directory_lock.so")

  defp build(compiler, include) do
    output = target()
    File.mkdir_p!(Path.dirname(output))
    temporary = output <> ".#{System.pid()}.tmp"

    try do
      flags = ~w(-std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared)

      case System.cmd(compiler, flags ++ ["-I", include, @source, "-o", temporary],
             stderr_to_stdout: true
           ) do
        {_, 0} ->
          File.rename!(temporary, output)

        {message, status} ->
          Mix.raise("Linux directory lock build failed (#{status}): #{message}")
      end
    after
      File.rm(temporary)
    end
  end
end
