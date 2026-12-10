# Banking77 intent classifier

The router suggests an intent for an English banking support ticket. Its CPU pipeline combines word unigrams and bigrams with character 3-grams and 4-grams inside word boundaries. A multinomial logistic regression classifier ranks the 77 intents from the resulting TF-IDF features. The worker loads the 4.9 MB fitted artifact from disk and returns the top three classes. Confidence is the classifier's probability estimate for the leading class. Out-of-domain text also receives a prediction, and confidence has not been calibrated separately.

## Reproduce training and evaluation

From the project root with Python 3.11, run

```sh
python -m pip install -r model/requirements.txt
python -m model.train
```

The command verifies both original CSV checksums, fits vocabulary, IDF weights and classifier only on the 10,003 official training messages, then evaluates all 3,080 official test messages. Each of the 77 intents has 40 test messages. The solver uses a fixed seed of 42. Training replaces the fitted bundle, metrics, intent list, and ten labeled examples in `model/artifacts/`. The examples are taken at equally spaced positions in the test CSV.

| Measure | Official test result |
| --- | ---: |
| Majority-class accuracy | 1.30% |
| Model top-1 accuracy | 91.43% |
| Model macro-F1 | 0.9146 |
| Correct intent among the first three suggestions | 97.53% |

The baseline always predicts the most frequent intent in the training set. Seven test texts also occur in training when case and whitespace are normalized. On the remaining 3,073 test messages, accuracy is 91.41% and macro-F1 is 0.9144. These figures describe the released benchmark. [Machine-readable results](artifacts/metrics.json)

One short test example illustrates ambiguity. The text “How do I locate my card?” is labeled `card_arrival`. The model proposes `get_physical_card` with a score of 0.132. A bank support employee can correct the suggested route. [Labeled examples](artifacts/demo.json)

## Data and attribution

BANKING77 was released by PolyAI with Iñigo Casanueva, Tadas Temčinas, Daniela Gerz, Matthew Henderson and Ivan Vulić, *Efficient Intent Detection with Dual Sentence Encoders* (2020). The files `data/train.csv` and `data/test.csv` are unmodified copies from upstream commit `57ec275d8078af65b7731c2a98be812d844a6d6b`. They are distributed under Creative Commons Attribution 4.0 International. The generated model and the annotations in the example predictions are this project's work. [Original dataset](https://github.com/PolyAI-LDN/task-specific-datasets/tree/57ec275d8078af65b7731c2a98be812d844a6d6b/banking_data) · [Paper](https://arxiv.org/abs/2003.04807) · [Upstream data license](data/LICENSE)
