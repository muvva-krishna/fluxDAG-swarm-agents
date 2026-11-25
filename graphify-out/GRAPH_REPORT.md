# Graph Report - FluxDAG  (2026-11-25)

## Corpus Check
- 676 files · ~72,525,756 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 47 file(s) not represented in the graph (top: .jsonl 13, (none) 9, .tests 8)

## Summary
- 2312 nodes · 5041 edges · 194 communities (93 shown, 101 thin omitted)
- Extraction: 93% EXTRACTED · 7% INFERRED · 0% AMBIGUOUS · INFERRED: 348 edges (avg confidence: 0.89)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- lcb_runner.py
- re
- Graph
- Message
- copy
- run_webshop.py
- CodeWriting
- CombineAnswer
- GaiaPromptSet
- TravelSimulator
- HumanEval/utils.py
- PromptSetRegistry
- typing
- async_llm.py
- AsyncLLM
- Node
- generate_prompt
- Path
- MiniCrosswordsEnv
- util.py
- .get
- travel.py
- json
- SimpleLogger
- GPTSwarm/README.md
- CompositeGraph
- readers.py
- openai
- llmlp_gen_mmlu_listwise.py
- run_incre.py
- random
- gmail.py
- os
- MMLU/LLM_Neuron.py
- AMCBenchmark
- ._optimize_graph
- JudgeNeuron
- gpt4v_chat.py
- Swarm
- interface.py
- eval_math.py
- CrosswordsPromptSet
- demo/utils.py
- MMLU/utils.py
- DROPBenchmark
- run_humaneval.py
- steps
- BruteForceStep
- HumanEvalPromptSet
- Memory
- SubAgent
- run_adapt.py
- Test
- ppt.py
- optimizer.py
- sanitize.py
- chemical.py
- app.py
- run.py
- ConvergenceUtils
- LiveCodeBench
- CoLLMLP
- Accuracy
- environment/__init__.py
- BaseDataset
- operators.py
- pydantic
- visualize.py
- BaseBenchmark
- HumanEvalBenchmark
- MATHBenchmark
- TokenUsageTracker
- DirectAnswer
- LLMLP
- ast
- bing_service.py
- DataUtils
- .__init__
- AccessTerminatedException
- BaseAgent
- HotpotQABenchmark
- CodeFormatter
- MMLUDataset
- CoTStep
- run_textcraft.py
- arxiv.py
- MBPPBenchmark
- XmlFormatter
- Programmer
- scripts/utils/code.py
- AccessTerminatedException
- AccessTerminatedException
- Singleton
- llmlp_gen_math_listwise_deeper_markov.py
- llmlp_gen_math_listwise_cot.py
- BBHBenchmark
- GPQABenchmark
- LairBenchmark
- WSCBenchmark
- Evaluator
- LLMNeuron
- UnitestGeneration
- IMGReader
- GPT4VChat
- database.py
- demo/LLM_Neuron.py
- screenshot.py
- LLMLP
- eval_mmlu.py
- DyLAN
- main
- pytest.yml
- AdversarialAnswer
- CrosswordsEvaluator
- question_scorer
- GenerateQuery
- translate.py
- TDAG: Multi-Agent Framework
- interpreter.py
- ChemicalPropAPI
- numpy
- Evaluator
- llmlp_listwise_mmlu.py
- <model_name>
- AnswerGenerate
- FinalDecision
- Planner
- shell.py
- HumanEval/LLM_Neuron.py
- run_DyLAN.py
- llmlp_listwise_human_eval.py
- TDAG (`arXiv:2402.10178`)
- Run the following commands to reproduce our experiments in the paper
- DyLAN (`arXiv:2310.02170`) & MacNet (`arXiv:2406.07155`)
- DAAO (2025) & AdaptOrch (Feb 2026)
- GoAgent (2026) & Terrarium (Oct 2025)
- PromptTemplate
- HumanEval/prompt_lib.py
- WikiSearch
- AgentGenerator
- UpdateAgent
- LoggingMiddleware
- LLMConfig
- pandas
- fallback_sanitize_with_ast
- check_function_result
- initialize_log_file
- gaia/README.md
- gptswarm

## God Nodes (most connected - your core abstractions)
1. `Message` - 57 edges
2. `Graph` - 49 edges
3. `PromptSetRegistry` - 44 edges
4. `BaseBenchmark` - 40 edges
5. `Node` - 38 edges
6. `AsyncLLM` - 31 edges
7. `Swarm` - 31 edges
8. `generate_prompt()` - 30 edges
9. `AgentRegistry` - 28 edges
10. `MiniCrosswordsEnv` - 28 edges

## Surprising Connections (you probably didn't know these)
- `3. Key Takeaways for `FluxDAG`` --references--> `Operator`  [INFERRED]
  docs/papers/02_GPTSwarm_and_AFlow_Optimizable_Agent_Graphs.md → reference_repos/AFlow/scripts/operators.py
- `1. Concept & Codebase Inventory` --references--> `CompositeGraph`  [INFERRED]
  docs/RESEARCH_AND_ARCHITECTURE_MAPPING.md → reference_repos/GPTSwarm/swarm/graph/composite_graph.py
- `Custom Datasets` --references--> `BaseBenchmark`  [INFERRED]
  reference_repos/AFlow/README.md → reference_repos/AFlow/benchmarks/benchmark.py
- `2. AFlow: Automating Agentic Workflow Generation via MCTS` --references--> `Test`  [INFERRED]
  docs/papers/02_GPTSwarm_and_AFlow_Optimizable_Agent_Graphs.md → reference_repos/AFlow/scripts/operators.py
- `1. Concept & Codebase Inventory` --references--> `Test`  [INFERRED]
  docs/RESEARCH_AND_ARCHITECTURE_MAPPING.md → reference_repos/AFlow/scripts/operators.py

## Import Cycles
- None detected.

## Communities (194 total, 101 thin omitted)

### Community 0 - "lcb_runner.py"
Cohesion: 0.07
Nodes (17): call_method(), Capturing, clean_if_name(), CODE_TYPE, compile_code(), convert_line_to_decimals(), get_function(), get_stripped_lines() (+9 more)

### Community 1 - "re"
Cohesion: 0.13
Nodes (6): check_correctness(), _temp_run(), main(), ModelWorkflow, Colors, Workflow

### Community 2 - "Graph"
Cohesion: 0.14
Nodes (7): AgentRegistry, CrosswordsReflection, NormalIO, ToolIO, WebIO, CodeIO, Graph

### Community 3 - "Message"
Cohesion: 0.11
Nodes (10): Message, Status, gpt_achat(), gpt_chat(), GPTChat, LLM, LLMRegistry, MockLLM (+2 more)

### Community 4 - "copy"
Cohesion: 0.19
Nodes (6): GlobalMemory, MetaPromptOptimizer, Cost, configure_logging(), main(), swarmlog()

### Community 5 - "run_webshop.py"
Cohesion: 0.11
Nodes (24): buy(), chat_gpt(), clean_str(), custom_webshop_run(), detail_match(), execute(), executor(), fetch_args() (+16 more)

### Community 6 - "CodeWriting"
Cohesion: 0.10
Nodes (10): CodeWriting, executor_factory(), ExecuteResult, Executor, function_with_timeout(), PropagatingThread, to_jsonl(), get_call_str() (+2 more)

### Community 7 - "CombineAnswer"
Cohesion: 0.11
Nodes (6): ToolTOT, TOT, CombineAnswer, FileAnalyse, WebSearch, test_run()

### Community 9 - "TravelSimulator"
Cohesion: 0.10
Nodes (10): CityDurationConstraint, Constraint, create_object(), get_opening_hours(), get_place_duration(), get_ticket(), parse_datetime(), query_database() (+2 more)

### Community 11 - "HumanEval/utils.py"
Cohesion: 0.09
Nodes (15): check_function_result(), unsafe_execute(), extract_last_python_code_block(), generate_answer(), get_mmlu_qa_pairs(), get_unit_test_output(), function_with_timeout(), listwise_ranker_2() (+7 more)

### Community 12 - "PromptSetRegistry"
Cohesion: 0.14
Nodes (7): parse_response(), BranchingStep, CrosswordsOperation, GreedySteps, Reflection, ReturnAll, PromptSetRegistry

### Community 13 - "typing"
Cohesion: 0.13
Nodes (3): get_combine_materials(), PromptSet, test_prompt_set_registry()

### Community 14 - "async_llm.py"
Cohesion: 0.10
Nodes (4): ModelPricing, BaseFormatter, FormatError, TextFormatter

### Community 15 - "AsyncLLM"
Cohesion: 0.14
Nodes (7): AsyncLLM, Custom, CustomCodeGenerate, Format, MdEnsemble, Operator, ScEnsemble

### Community 17 - "generate_prompt"
Cohesion: 0.12
Nodes (5): MainAgent, Executor, PSAgent, ReactAgent, generate_prompt()

### Community 18 - "Path"
Cohesion: 0.11
Nodes (11): ExcelReader, HTMLReader, JSONLReader, LaTexReader, MarkdownReader, PDFReader, PPTXReader, Reader (+3 more)

### Community 19 - "MiniCrosswordsEnv"
Cohesion: 0.12
Nodes (3): MiniCrosswordsEnv, is_node_useful(), test()

### Community 20 - "util.py"
Cohesion: 0.11
Nodes (13): parse_question_answer(), find_math_answer(), parse_question_answer(), find_math_answer(), clean_numbers(), _clean_numbers(), _fix_a_slash_b(), _fix_fracs() (+5 more)

### Community 22 - "travel.py"
Cohesion: 0.12
Nodes (9): invoke_function(), run(), run_item(), invoke_function(), run(), run_item(), ConfigManager, execute_sql() (+1 more)

### Community 23 - "json"
Cohesion: 0.17
Nodes (9): generate_random_indices(), log_mismatch(), split_data_set(), read_json_file(), write_json_file(), get_json_refined(), json_to_jsonl(), jsonl_to_json() (+1 more)

### Community 24 - "SimpleLogger"
Cohesion: 0.16
Nodes (4): LogLevel, SimpleLogger, test_in_app_scenario(), test_logger()

### Community 25 - "GPTSwarm/README.md"
Cohesion: 0.09
Nodes (20): Configure the package for local development, How to run tests, New way (poetry), Old way (setuptools), Packaging instructions, Poetry, Run code coverage, This is a guide for developers to contribute to the codebase (+12 more)

### Community 26 - "CompositeGraph"
Cohesion: 0.14
Nodes (4): CompositeGraph, ConnectDistribution, EdgeWiseDistribution, MRFDist

### Community 27 - "readers.py"
Cohesion: 0.12
Nodes (5): DOCXReader, FileReader, GeneralReader, PythonReader, ZipReader

### Community 28 - "openai"
Cohesion: 0.11
Nodes (7): main(), set_rd_seed(), extract_dimensions(), generate_image(), generate_images(), process_tasks(), load_agents_info()

### Community 29 - "llmlp_gen_mmlu_listwise.py"
Cohesion: 0.13
Nodes (5): check_reach_consensus(), generate_answer(), parse_answer(), parse_ranks(), solve_math_problems()

### Community 30 - "run_incre.py"
Cohesion: 0.16
Nodes (11): VerifyAgent, check_item(), extend_skill(), generate_solution(), invoke_function(), run(), run_item(), subagent_handle() (+3 more)

### Community 31 - "random"
Cohesion: 0.29
Nodes (3): batched_evaluator(), optimize(), test_optimizer()

### Community 32 - "gmail.py"
Cohesion: 0.14
Nodes (8): EmailSchema, get_service(), list_recent_emails(), send_email(), send_test_email(), CalendarEvent, get_service(), insert_event()

### Community 33 - "os"
Cohesion: 0.17
Nodes (7): download(), download_file(), extract_tar_gz(), process_dataset(), test_download(), download(), mmlu_data()

### Community 34 - "MMLU/LLM_Neuron.py"
Cohesion: 0.13
Nodes (5): listwise_ranker_2(), LLMEdge, LLMNeuron, find_array(), parse_ranks()

### Community 37 - "JudgeNeuron"
Cohesion: 0.14
Nodes (3): JudgeNeuron, LLMNeuron, find_array()

### Community 38 - "gpt4v_chat.py"
Cohesion: 0.18
Nodes (3): MockVisualLLM, VisualLLMRegistry, VisualLLM

### Community 39 - "Swarm"
Cohesion: 0.18
Nodes (6): main(), parse_args(), MergingStrategy, Swarm, test_adversarial(), test_swarm()

### Community 40 - "interface.py"
Cohesion: 0.14
Nodes (4): LLMsConfig, aflow_inference(), load_best_round(), load_workflow_class()

### Community 41 - "eval_math.py"
Cohesion: 0.16
Nodes (12): compute_accuracy(), most_frequent(), parse_yes_no(), solve_math_problems(), sum_tokens(), check_reach_consensus(), most_frequent(), check_reach_consensus() (+4 more)

### Community 43 - "demo/utils.py"
Cohesion: 0.18
Nodes (13): extract_math_answer(), _fix_a_slash_b(), _fix_fracs(), _fix_sqrt(), get_math_qa_pairs(), find_math_answer(), parse_single_qa_math(), get_mmlu_qa_pairs() (+5 more)

### Community 44 - "MMLU/utils.py"
Cohesion: 0.18
Nodes (13): extract_math_answer(), _fix_a_slash_b(), _fix_fracs(), _fix_sqrt(), get_math_qa_pairs(), find_math_answer(), parse_single_qa_math(), get_mmlu_qa_pairs() (+5 more)

### Community 46 - "DROPBenchmark"
Cohesion: 0.14
Nodes (3): DROPBenchmark, Custom Evaluation Function via Benchmark Class, Example

### Community 47 - "run_humaneval.py"
Cohesion: 0.20
Nodes (7): dataloader(), load_result(), main(), CodeReact, OptimizableOperation, optimize(), Time

### Community 48 - "steps"
Cohesion: 0.12
Nodes (17): GOOGLE_API_KEY, GOOGLE_CSE_ID, jobs, pytest_test, runs-on, steps, strategy, env (+9 more)

### Community 49 - "BruteForceStep"
Cohesion: 0.12
Nodes (3): CrosswordsBruteForceOpt, CrosswordsToT, BruteForceStep

### Community 51 - "Memory"
Cohesion: 0.18
Nodes (3): Memory, format_item(), format_items_for_id()

### Community 53 - "run_adapt.py"
Cohesion: 0.22
Nodes (12): invoke_function(), plan_and_run(), run(), run_item(), subagent_handle(), subagent_handle2(), invoke_function(), run() (+4 more)

### Community 54 - "Test"
Cohesion: 0.14
Nodes (12): 1. GPTSwarm: Agents as Computational Graphs, 2. AFlow: Automating Agentic Workflow Generation via MCTS, 3. Key Takeaways for `FluxDAG`, GPTSwarm (`arXiv:2402.16823`) & AFlow (`arXiv:2410.10762`), 1. Concept & Codebase Inventory, 2. Lessons from Our `MemLoom` Swarm Coordinator (`0c573241`), 3. Target Unified Architecture: `FluxDAG`, 4. Core Engineered Modules to Build Next (+4 more)

### Community 55 - "ppt.py"
Cohesion: 0.23
Nodes (11): add_first_page(), add_text_image_page(), add_text_page(), AddFirstPageModel, AddTextImagePageModel, AddTextPageModel, create_file(), CreateFileModel (+3 more)

### Community 56 - "optimizer.py"
Cohesion: 0.16
Nodes (4): create_llm_instance(), GraphOptimize, Optimizer, EvaluationUtils

### Community 57 - "sanitize.py"
Cohesion: 0.18
Nodes (8): code_extract(), get_definition_name(), get_deps(), dfs_get_deps(), has_return_statement(), NodeType, syntax_check(), traverse_tree()

### Community 58 - "chemical.py"
Cohesion: 0.18
Nodes (8): get_allname(), get_id(), get_id_by_struct(), get_name(), get_prop(), GetIDResponse, GetNameResponse, GetStructureResponse

### Community 59 - "app.py"
Cohesion: 0.22
Nodes (7): add_new_eval(), get_dataframe_from_results(), refresh(), format_error(), format_log(), format_warning(), model_hyperlink()

### Community 60 - "run.py"
Cohesion: 0.14
Nodes (11): AFlow: Automating Agentic Workflow Generation, Citation, Custom Datasets, Datasets, Experimental Datasets, Framework Components, Quick Start, Reproduce the Results in the Paper (+3 more)

### Community 62 - "LiveCodeBench"
Cohesion: 0.18
Nodes (3): evaluate_generations_by_problem(), LiveCodeBench, TimeoutError

### Community 65 - "environment/__init__.py"
Cohesion: 0.20
Nodes (4): BingSearchEngine, BoChaSearchEngine, GoogleSearchEngine, SearchAPIEngine

### Community 67 - "operators.py"
Cohesion: 0.33
Nodes (9): AnswerGenerateOp, CodeGenerateOp, FormatOp, GenerateOp, MdEnsembleOp, ReflectionTestOp, ReviewOp, ReviseOp (+1 more)

### Community 68 - "pydantic"
Cohesion: 0.18
Nodes (4): evaluate(), Expression, QueryItem, wolframalpha_query()

### Community 69 - "visualize.py"
Cohesion: 0.23
Nodes (5): generate_color_map(), GPTSwarmVis(), Graph, Node, test_visualize()

### Community 70 - "BaseBenchmark"
Cohesion: 0.29
Nodes (3): BaseBenchmark, sem_evaluate(), How to Use

### Community 71 - "HumanEvalBenchmark"
Cohesion: 0.19
Nodes (3): HumanEvalBenchmark, TimeoutError, sanitize()

### Community 74 - "DirectAnswer"
Cohesion: 0.19
Nodes (3): IO, DirectAnswer, test_io()

### Community 76 - "ast"
Cohesion: 0.23
Nodes (6): anal_imp.sh script, process_lists(), exp_mmlu.sh script, process_lists(), operation_parser(), plan_parser()

### Community 77 - "bing_service.py"
Cohesion: 0.24
Nodes (5): BingAPI, bing_search(), load_page(), PageItem, QueryItem

### Community 80 - "AccessTerminatedException"
Cohesion: 0.18
Nodes (4): generate_answer(), generate_answer(), AccessTerminatedException, OutOfQuotaException

### Community 85 - "CoTStep"
Cohesion: 0.21
Nodes (3): COT, CoTStep, test_cot()

### Community 86 - "run_textcraft.py"
Cohesion: 0.30
Nodes (9): convert_messages(), fetch_args(), llm(), parse_expression(), plan_and_run(), plan_llm(), plan_to_args(), print_completion() (+1 more)

### Community 87 - "arxiv.py"
Cohesion: 0.22
Nodes (3): ArxivSearch, ArxivQuery, get_arxiv_article_information()

### Community 91 - "scripts/utils/code.py"
Cohesion: 0.24
Nodes (4): CodeDataset, extract_test_cases(), extract_test_cases_from_jsonl(), test_case_2_test_function()

### Community 92 - "AccessTerminatedException"
Cohesion: 0.20
Nodes (3): AccessTerminatedException, generate_answer(), OutOfQuotaException

### Community 93 - "AccessTerminatedException"
Cohesion: 0.20
Nodes (3): AccessTerminatedException, generate_answer(), OutOfQuotaException

### Community 94 - "Singleton"
Cohesion: 0.24
Nodes (5): cost_count(), CompletionTokens, Mode, PromptTokens, Singleton

### Community 104 - "IMGReader"
Cohesion: 0.22
Nodes (4): AudioReader, IMGReader, VideoReader, test_llm_factory()

### Community 106 - "database.py"
Cohesion: 0.29
Nodes (4): execute_sql(), execute_sqlite(), SQLRequest, query_weather()

### Community 108 - "demo/LLM_Neuron.py"
Cohesion: 0.25
Nodes (3): listwise_ranker_2(), LLMEdge, parse_ranks()

### Community 109 - "screenshot.py"
Cohesion: 0.31
Nodes (4): bytes_to_data_url(), capture_screenshot(), ScreenshotRequest, ScreenshotResponse

### Community 111 - "eval_mmlu.py"
Cohesion: 0.31
Nodes (5): compute_accuracy(), most_frequent(), parse_answer(), parse_yes_no(), solve_math_problems()

### Community 112 - "DyLAN"
Cohesion: 0.22
Nodes (8): Acknowledgement, Demo / Quick Start, DyLAN, Installation, Overview, Run Experiments, Structure of the folder, Usage

### Community 113 - "main"
Cohesion: 0.31
Nodes (5): dataloader(), main(), parse_args(), JSONReader, YAMLReader

### Community 114 - "pytest.yml"
Cohesion: 0.22
Nodes (8): name, on, pull_request, push, permissions, contents, branches, branches

### Community 116 - "CrosswordsEvaluator"
Cohesion: 0.33
Nodes (3): CrosswordsEvaluator, evaluate(), test_evaluate()

### Community 117 - "question_scorer"
Cohesion: 0.36
Nodes (4): normalize_number_str(), normalize_str(), question_scorer(), split_string()

### Community 119 - "translate.py"
Cohesion: 0.33
Nodes (4): translate(), translate_text(), TranslateRequest, TranslateResponse

### Community 120 - "TDAG: Multi-Agent Framework"
Cohesion: 0.22
Nodes (8): Configuration, Dataset, Getting Started, Installation, Prerequisites, Starting the Server, TDAG: Multi-Agent Framework, Usage

### Community 121 - "interpreter.py"
Cohesion: 0.39
Nodes (4): execute_python(), Item, modify_code_to_print_last_expr(), run_code()

### Community 123 - "numpy"
Cohesion: 0.46
Nodes (4): encode_tasks(), find_similar_tasks(), get_prompt(), get_similarity()

### Community 124 - "Evaluator"
Cohesion: 0.54
Nodes (5): Evaluator, make_swarm(), test_dataset(), test_evaluator(), test_optimization()

### Community 125 - "llmlp_listwise_mmlu.py"
Cohesion: 0.33
Nodes (3): exp_mmlu_allsubset.sh script, main(), set_rd_seed()

### Community 126 - "<model_name>"
Cohesion: 0.29
Nodes (6): api_key, api_type, base_url, temperature, models, <model_name>

### Community 130 - "shell.py"
Cohesion: 0.48
Nodes (3): execute_shell_command(), ShellCommandModel, ShellCommandResultModel

### Community 133 - "llmlp_listwise_human_eval.py"
Cohesion: 0.40
Nodes (3): exp_human_eval.sh script, main(), set_rd_seed()

### Community 134 - "TDAG (`arXiv:2402.10178`)"
Cohesion: 0.33
Nodes (5): 1. Core Problem Solved, 2. Architecture & Mechanisms, 3. Data Structures & Primitives for `FluxDAG`, 4. Limitations (What `FluxDAG` Must Improve), TDAG (`arXiv:2402.10178`)

### Community 135 - "Run the following commands to reproduce our experiments in the paper"
Cohesion: 0.33
Nodes (5): **GAIA**, **HumanEval**, **Mini Crosswords**, **MMLU**, Run the following commands to reproduce our experiments in the paper

### Community 136 - "DyLAN (`arXiv:2310.02170`) & MacNet (`arXiv:2406.07155`)"
Cohesion: 0.40
Nodes (4): 1. DyLAN: Dynamic LLM-Agent Network, 2. MacNet: Scaling Multi-Agent Collaboration via DAGs, 3. Key Takeaways for `FluxDAG`, DyLAN (`arXiv:2310.02170`) & MacNet (`arXiv:2406.07155`)

### Community 137 - "DAAO (2025) & AdaptOrch (Feb 2026)"
Cohesion: 0.40
Nodes (4): 1. DAAO: Difficulty-Aware Agentic Orchestration, 2. AdaptOrch: Task-Adaptive Multi-Agent Orchestration, 3. Key Takeaways for `FluxDAG`, DAAO (2025) & AdaptOrch (Feb 2026)

### Community 138 - "GoAgent (2026) & Terrarium (Oct 2025)"
Cohesion: 0.40
Nodes (4): 1. GoAgent: Group-of-Agents + Conditional Information Bottleneck (CIB), 2. Terrarium: Revisiting the Blackboard Architecture, 3. Key Takeaways for `FluxDAG`, GoAgent (2026) & Terrarium (Oct 2025)

## Knowledge Gaps
- **1 isolated node(s):** `gptswarm`
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 860 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **101 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `jobs` connect `steps` to `pytest.yml`?**
  _High betweenness centrality (0.034) - this node is a cross-community bridge._
- **Are the 17 inferred relationships involving `Message` (e.g. with `AdversarialAnswer` and `CombineAnswer`) actually correct?**
  _`Message` has 17 INFERRED edges - model-reasoned connections that need verification._
- **What connects `gptswarm` to the rest of the system?**
  _1 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `lcb_runner.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06968641114982578 - nodes in this community are weakly interconnected._
- **Why does `ConvergenceUtils` connect `ConvergenceUtils` to `optimizer.py`?**
  _High betweenness centrality (0.033) - this node is a cross-community bridge._
- **Should `re` be split into smaller, more focused modules?**
  _Cohesion score 0.12564102564102564 - nodes in this community are weakly interconnected._
- **Should `Graph` be split into smaller, more focused modules?**
  _Cohesion score 0.14102564102564102 - nodes in this community are weakly interconnected._