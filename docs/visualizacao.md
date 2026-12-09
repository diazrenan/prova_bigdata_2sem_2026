# Visualização de Dados — MercadoFacil

Este documento apresenta as visualizações geradas a partir dos resultados consolidados do pipeline analítico (`dashboard_dataset.csv`), detalhando a pergunta de negócio, a leitura dos dados e a justificativa visual de cada gráfico.

---

## 1. Receita por Categoria

![Receita Total Realizada por Categoria](img/grafico_receita_categoria.png)

* **Pergunta de negócio:** Qual é o faturamento total realizado por cada categoria de produto na MercadoFacil e como elas se comparam em volume financeiro absoluto?
* **Leitura:** O gráfico mostra que a categoria **Livros** lidera a receita do marketplace com **R$ 885,52**, seguida por **Eletrônicos** (**R$ 679,58**) e **Moda** (**R$ 251,16**), evidenciando uma diferença de mais de R$ 634,00 entre a primeira e a terceira colocada.
* **Justificativa:** O gráfico de barras horizontais é o mais adequado para comparar magnitudes entre categorias discretas, pois posiciona todos os valores a partir de uma linha de base comum no eixo horizontal, facilita a leitura direta dos nomes das categorias no eixo vertical sem inclinação de rótulos e permite perceber imediatamente a distância financeira e o ranqueamento entre elas.

---

## 2. Participação Percentual por Categoria

![Participação Percentual na Receita por Categoria](img/grafico_participacao_categoria.png)

* **Pergunta de negócio:** Qual é a representatividade percentual (*share*) de cada categoria na composição da receita total da plataforma?
* **Leitura:** O gráfico mostra que **Livros** concentra quase metade do faturamento total (**48,76%**), enquanto **Eletrônicos** responde por **37,42%** e **Moda** representa **13,83%**, indicando que as duas principais categorias somam **86,18%** de toda a receita gerada.
* **Justificativa:** O gráfico de setores (pizza) é adequado para evidenciar a relação **parte-todo** quando há um número reduzido de categorias (3 categorias), permitindo visualizar de forma intuitiva como o faturamento total (100%) está distribuído entre os segmentos e destacando a concentração de receita nos setores líderes.
