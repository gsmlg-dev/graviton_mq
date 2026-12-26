Code.require_file("../../build/project.exs", __DIR__)
Code.require_file("lib/native/compiler.exs", __DIR__)

defmodule GravitonMQCore.MixProject do
  use Mix.Project

  def project do
    [
      app: :graviton_mq_core,
      compilers: [:graviton_directory_lock | Mix.compilers()],
      version: GravitonMQ.Build.version(),
      description: "Protocol-independent data and storage contracts for GravitonMQ",
      package: GravitonMQ.Build.package(),
      elixir: GravitonMQ.Build.elixir_requirement(),
      build_path: "../../_build",
      config_path: "../../config/config.exs",
      deps_path: "../../deps",
      lockfile: "../../mix.lock",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  defp deps, do: []
end
