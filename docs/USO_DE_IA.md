# Registro de Uso de Inteligência Artificial — MercadoFacil

Este documento registra as consultas pontuais feitas a ferramentas de Inteligência Artificial Generativa durante o desenvolvimento do projeto **MercadoFacil**. Todo o desenho, implementação, execução e validação foram conduzidos por mim, utilizando a IA como apoio consultivo para tirar dúvidas conceituais, revisar código já escrito e conferir restrições de ambiente.

---

## Registro 1 — Conferência do Cálculo de Blocos HDFS (128 MB)

- **Data, ferramenta e modelo:** 07/12/2026 — Google Gemini (modelo Gemini).
- **Etapa da prova:** Parte A / Documentação (`docs/fundamentos.md`).
- **Pergunta feita (literal):** *"Para o arquivo events.jsonl em escala com 653.947.457 bytes, meu cálculo de 5 blocos lógicos no HDFS (bloco de 128 MB) e 15 blocos físicos com fator de replicação 3 está correto?"*
- **Resumo da resposta:** A IA confirmou que o raciocínio estava correto, detalhando a conversão de `653.947.457 bytes` para `623,65 MiB` (base 1024), a divisão por `128 MiB` (`4,872` $\rightarrow$ arredondado para cima em `5` blocos lógicos) e a multiplicação pelo fator de replicação `3` (`15` réplicas físicas, totalizando `~1,83 GiB`).
- **O que aproveitou, o que descartou e por quê:** Aproveitei a confirmação da diferença entre unidades binárias ($\text{MiB}/\text{GiB}$) e decimais ($\text{MB}$) para deixar a memória de cálculo clara em `docs/fundamentos.md`. Descartei exemplos genéricos com tamanhos arredondados, mantendo exclusivamente os valores reais do meu arquivo gerado localmente.
- **Como validou a resposta:** Conferi o tamanho exato em bytes do `events.jsonl` gerado pelo `gerar_dados.py --modo escala` no sistema de arquivos e validei a divisão manualmente em Python.

---

## Registro 2 — Revisão Conceitual de Data Leakage e Baseline ZeroR no `ml.py`

- **Data, ferramenta e modelo:** 07/12/2026 — Google Gemini (modelo Gemini).
- **Etapa da prova:** Parte A (`ml.py`) e Parte C (`docs/analise.md`).
- **Pergunta feita (literal):** *"No meu script ml.py com DecisionTreeClassifier e split 70/30, por que a acurácia dá 100% se eu deixar a coluna event_type_idx e cai para 88,89% quando eu removo ela?"*
- **Resumo da resposta:** A IA explicou que manter `event_type_idx` causa *data leakage* (vazamento de dados), pois essa coluna é codificada diretamente a partir de `event_type`, que é a mesma origem da variável alvo `converteu` (`purchase`). Também apontou a importância de comparar o resultado sem *leakage* contra a baseline **ZeroR** devido ao desbalanceamento de 90%/10% da base.
- **O que aproveitou, o que descartou e por quê:** Aproveitei o diagnóstico do *data leakage* para confirmar que a remoção de `event_type_idx` no meu `ml.py` estava correta e inclui a comparação contra o ZeroR na análise crítica de `docs/analise.md`. Descartei qualquer sugestão de alterar o `test_size=0.3` exigido pelo enunciado.
- **Como validou a resposta:** Rodei o `ml.py` localmente com `seed=42` e `test_size=0.3`, conferindo a matriz de confusão e a acurácia real (`88,89%` na amostra e `~90%` em escala) contra a proporção de classes de `features.parquet`.

---

## Registro 3 — Diagnóstico de Erro de SCP no S3 do AWS Academy Learner Lab

- **Data, ferramenta e modelo:** 07/12/2026 — Google Gemini (modelo Gemini).
- **Etapa da prova:** Parte B (`infra/versions.tf`, `infra/main.tf`).
- **Pergunta feita (literal):** *"Ao rodar terraform apply no Learner Lab com aws_s3_bucket, recebi erro de AccessDenied em GetBucketAccelerateConfiguration e GetBucketReplication. Como contornar isso sem criar roles IAM?"*
- **Resumo da resposta:** A IA esclareceu que o provider `hashicorp/aws` 5.x faz chamadas extras de leitura de atributos bloqueadas pelas *Service Control Policies* (SCP) do Learner Lab, indicando como alternativa o recurso `awscc_s3_bucket` (provider `hashicorp/awscc`), além de alertar que `aws s3 rm --recursive` não apaga versões antigas nem deve usar `|| true` para não esconder erros no `destroy`.
- **O que aproveitou, o que descartou e por quê:** Apliquei no meu `main.tf` e `versions.tf` o `awscc_s3_bucket` com `public_access_block_configuration` e adicionei um `null_resource` com `boto3` (`object_versions.delete()`) para esvaziar o bucket antes do `destroy`. Descartei o uso de `aws s3 rm --recursive || true` após identificar que ele poderia deixar objetos residuais e mascarar falhas de permissão.
- **Como validou a resposta:** Executei `terraform init`, `terraform validate`, `terraform plan`, `terraform apply` e `terraform destroy` diretamente na minha conta do AWS Academy Learner Lab (`us-east-1`), verificando a criação e a remoção completa dos recursos no console AWS.

---

## Registro 4 — Revisão das Regras de Quarentena e `Job.init()` no `glue_job.py`

- **Data, ferramenta e modelo:** 07/12/2026 — Google Gemini (modelo Gemini).
- **Etapa da prova:** Parte B (`glue_job.py`) e Parte C (`REGRAS_SILVER.md`).
- **Pergunta feita (literal):** *"Revise meu glue_job.py: a inicialização do Job no Glue e a separação dos registros inválidos de eventos e produtos para quarentena em Parquet estão corretas?"*
- **Resumo da resposta:** A IA apontou que o segundo argumento de `glue_job.init()` deve receber exatamente o dicionário retornado por `getResolvedOptions(sys.argv, ["JOB_NAME", "bucket_name"])` (e não um dicionário montado manualmente) e revisou as condições de filtro para gravar os rejeitados em `quarentena/events` e `quarentena/products` com a coluna `motivo_rejeicao`.
- **O que aproveitou, o que descartou e por quê:** Corrigi a chamada de `glue_job.init(glue_args["JOB_NAME"], glue_args)` no meu código e mantive a lógica de quarentena segregada para eventos e produtos. Descartei a primeira abordagem de passar apenas um dicionário parcial no `init()`, que causaria falha na inicialização do contexto do Glue.
- **Como validou a resposta:** Testei o `glue_job.py` primeiro em modo local (`--input` e `--output`) e depois executei o job na AWS (`aws glue start-job-run`), confirmando o status `SUCCEEDED` e inspecionando os arquivos Parquet gravados nas pastas `silver/`, `gold/` e `quarentena/` no S3.

---

## Registro 5 — Revisão de Consistência entre Documentação e Código Real

- **Data, ferramenta e modelo:** 07/12/2026 — Google Gemini (modelo Gemini).
- **Etapa da prova:** Parte C (`docs/nuvem.md`, `docs/api.md`, `DECISOES.md`).
- **Pergunta feita (literal):** *"Verifique se os endpoints documentados no meu api.md, as medições do Athena no nuvem.md e as descrições de wordcount/stream/ml no DECISOES.md batem exatamente com o que implementei nos scripts."*
- **Resumo da resposta:** A revisão apontou divergências que precisavam ser alinhadas ao código real: (1) os endpoints do `api.py` são `/receita-por-categoria`, `/receita-por-categoria/{categoria}`, `/top-categorias` (com `rank` inteiro e valores monetários como string) e `/resumo` (retornando `pipeline_summary.json`), com erros no formato `{"erro": "..."}`; (2) o `wordcount.py` não usa `lower()` e o `stream.py` não usa janela temporal; e (3) no `nuvem.md` deveriam constar apenas as métricas reais medidas no Athena (`0,15 KB` escaneados, `431 ms` de execução).
- **O que aproveitou, o que descartou e por quê:** Corrigi todos os arquivos Markdown para refletirem fielmente o comportamento real dos meus scripts e das minhas execuções na AWS, descartando exemplos genéricos ou valores não medidos.
- **Como validou a resposta:** Comparei cada documentação linha a linha com `api.py`, `wordcount.py`, `stream.py`, `ml.py` e com o histórico de consultas (*Recent queries*) do Amazon Athena.

---

## Reflexão Crítica sobre o Uso de IA

- **Onde a IA ajudou:** Funcionou bem como segunda opinião técnica para revisar meu código antes de rodar na nuvem, esclarecer mensagens de erro específicas de permissão (SCP) no AWS Academy Learner Lab e apontar inconsistências entre a documentação e a implementação real dos scripts.
- **Onde a IA errou:** Quando pedi sugestões de estrutura inicial para documentação ou exemplos, a IA chegou a sugerir nomes de endpoints genéricos diferentes do meu `api.py`, assumiu premissas incorretas sobre o código (como uso de `lower()` no `wordcount` e `window()` no `stream`) e incluiu estimativas hipotéticas onde eu precisava registrar apenas medições reais.
- **O que aprendeu:** A IA acelera a revisão e o diagnóstico de erros, mas não conhece os detalhes exatos do código nem do ambiente sem conferência explícita. Todo retorno precisa ser confrontado com os arquivos reais do repositório e validado com testes locais e na nuvem.