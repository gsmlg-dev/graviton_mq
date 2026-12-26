defmodule GravitonMQ.DependencyGraphTest do
  use ExUnit.Case, async: true

  @repo_root Path.expand("../../../..", __DIR__)

  @expected_dependencies %{
    graviton_mq_core: [],
    graviton_mq_storage: [:graviton_mq_core],
    graviton_mq_amqp10: [:graviton_mq_core],
    graviton_mq_mqtt: [:graviton_mq_core],
    graviton_mq_client: [:graviton_mq_core, :graviton_mq_amqp10, :graviton_mq_mqtt],
    graviton_mq_runtime: [
      :graviton_mq_core,
      :graviton_mq_storage,
      :graviton_mq_amqp10,
      :graviton_mq_mqtt
    ],
    graviton_mq: [:graviton_mq_runtime]
  }

  # ADR 0009: the owner authorized exactly these third-party network packages.
  # Any new third-party dependency must be added here deliberately.
  @expected_external_dependencies %{
    graviton_mq_core: [],
    graviton_mq_storage: [],
    graviton_mq_amqp10: [],
    graviton_mq_mqtt: [],
    graviton_mq_client: [{:ex_ssl, "== 1.0.0-rc.17"}, {:telemetry, "~> 1.0"}],
    graviton_mq_runtime: [{:hell, "== 1.0.0-rc.17"}, {:telemetry, "~> 1.0"}],
    graviton_mq: []
  }

  test "child Mix projects declare exactly the required internal dependency graph" do
    expected_apps = @expected_dependencies |> Map.keys() |> Enum.map(&Atom.to_string/1)
    actual_apps = child_apps()

    assert MapSet.new(expected_apps) == MapSet.new(actual_apps)

    declared =
      Map.new(actual_apps, fn app_name ->
        app = String.to_existing_atom(app_name)
        {app, declared_dependencies(app)}
      end)

    assert @expected_dependencies ==
             Map.new(declared, fn {app, {internal, _}} -> {app, internal} end)

    assert @expected_external_dependencies ==
             Map.new(declared, fn {app, {_, external}} -> {app, external} end)
  end

  test "umbrella and public child Mix project modules do not conflict" do
    project_modules =
      ["mix.exs" | Enum.map(Map.keys(@expected_dependencies), &"apps/#{&1}/mix.exs")]
      |> Enum.map(&Path.join(@repo_root, &1))
      |> Enum.map(&mix_project_module/1)

    assert GravitonMQ.Umbrella.MixProject in project_modules
    assert GravitonMQ.MixProject in project_modules
    assert length(project_modules) == length(Enum.uniq(project_modules))
  end

  test "root and child projects expose one centralized Elixir requirement" do
    shared_config = Path.join(@repo_root, "build/project.exs")
    assert File.exists?(shared_config)

    Code.require_file(shared_config)
    expected_requirement = GravitonMQ.Build.elixir_requirement()
    assert "~> 1.18.4" == expected_requirement

    project_files = [
      "mix.exs" | Enum.map(Map.keys(@expected_dependencies), &"apps/#{&1}/mix.exs")
    ]

    assert Enum.all?(project_files, fn relative_path ->
             @repo_root
             |> Path.join(relative_path)
             |> declared_elixir_requirement()
             |> Kernel.==(expected_requirement)
           end)
  end

  defp child_apps do
    @repo_root
    |> Path.join("apps/*/mix.exs")
    |> Path.wildcard()
    |> Enum.map(&(&1 |> Path.dirname() |> Path.basename()))
  end

  defp declared_dependencies(app) do
    ast =
      @repo_root
      |> Path.join("apps/#{app}/mix.exs")
      |> File.read!()
      |> Code.string_to_quoted!()

    {_ast, dependencies_ast} =
      Macro.prewalk(ast, nil, fn
        {:defp, _meta, [{:deps, _function_meta, arguments}, [do: body]]} = node, nil
        when arguments in [nil, []] ->
          {node, body}

        node, accumulator ->
          {node, accumulator}
      end)

    assert dependencies_ast != nil
    {dependencies, []} = Code.eval_quoted(dependencies_ast)

    Enum.reduce(dependencies, {[], []}, fn
      {dependency, [in_umbrella: true]}, {internal, external} ->
        {internal ++ [dependency], external}

      {dependency, requirement}, {internal, external}
      when is_atom(dependency) and is_binary(requirement) ->
        {internal, external ++ [{dependency, requirement}]}

      unexpected, _accumulator ->
        flunk("unexpected dependency declaration: #{inspect(unexpected)}")
    end)
  end

  defp mix_project_module(path) do
    ast = path |> File.read!() |> Code.string_to_quoted!()

    {_ast, module} =
      Macro.prewalk(ast, nil, fn
        {:defmodule, _meta, [{:__aliases__, _, aliases}, _body]} = node, nil ->
          {node, Module.concat(aliases)}

        node, accumulator ->
          {node, accumulator}
      end)

    module
  end

  defp declared_elixir_requirement(path) do
    ast = path |> File.read!() |> Code.string_to_quoted!()

    {_ast, requirement_ast} =
      Macro.prewalk(ast, nil, fn
        {:elixir, expression} = node, nil -> {node, expression}
        node, accumulator -> {node, accumulator}
      end)

    assert requirement_ast != nil, "missing :elixir requirement in #{path}"
    {requirement, []} = Code.eval_quoted(requirement_ast)
    requirement
  end
end
