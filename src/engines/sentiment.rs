//! Bag-of-words Naive Bayes sentiment classifier. Trains once, in single-digit
//! milliseconds, from the small embedded dataset in `sentiment_data` — no
//! model file, no download, no network call, no GPU. Runs inline in Event
//! Pulse's hot path so every ingested item gets scored with no added I/O and
//! no per-request cost, regardless of firehose volume.
//!
//! Limitation: unigram bag-of-words has no notion of negation ("not good"
//! scores as positive because of "good"). That's an accepted trade-off for a
//! lightweight, dependency-free demo classifier — not a claim of production
//! sentiment-analysis quality.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use super::sentiment_data::{NEGATIVE_EXAMPLES, POSITIVE_EXAMPLES};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sentiment {
    Positive,
    Neutral,
    Negative,
}

impl Sentiment {
    pub fn as_str(&self) -> &'static str {
        match self {
            Sentiment::Positive => "positive",
            Sentiment::Neutral => "neutral",
            Sentiment::Negative => "negative",
        }
    }
}

/// Multinomial Naive Bayes over two classes (positive / negative) with
/// Laplace (add-one) smoothing, so a word absent from one class' training
/// examples never zeroes out that class' probability outright. Inference is
/// 3-way: the log-odds score decides positive vs negative, and a magnitude
/// threshold around zero carves out "neutral" for text with no strong signal.
pub struct SentimentModel {
    word_log_odds: HashMap<String, f32>,
    class_log_prior_diff: f32, // log P(positive) - log P(negative)
    neutral_threshold: f32,
}

fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(|w| w.to_lowercase())
        .collect()
}

impl SentimentModel {
    pub fn train(positive: &[&str], negative: &[&str]) -> Self {
        let mut pos_counts: HashMap<String, u64> = HashMap::new();
        let mut neg_counts: HashMap<String, u64> = HashMap::new();
        let mut pos_total: u64 = 0;
        let mut neg_total: u64 = 0;

        for text in positive {
            for w in tokenize(text) {
                *pos_counts.entry(w).or_insert(0) += 1;
                pos_total += 1;
            }
        }
        for text in negative {
            for w in tokenize(text) {
                *neg_counts.entry(w).or_insert(0) += 1;
                neg_total += 1;
            }
        }

        let vocab: HashSet<&String> = pos_counts.keys().chain(neg_counts.keys()).collect();
        let vocab_size = vocab.len() as f32;

        let mut word_log_odds = HashMap::with_capacity(vocab.len());
        for word in vocab {
            let pos_c = *pos_counts.get(word).unwrap_or(&0) as f32;
            let neg_c = *neg_counts.get(word).unwrap_or(&0) as f32;
            // Laplace smoothing: (count + 1) / (class_total + vocab_size).
            let p_word_given_pos = (pos_c + 1.0) / (pos_total as f32 + vocab_size);
            let p_word_given_neg = (neg_c + 1.0) / (neg_total as f32 + vocab_size);
            word_log_odds.insert(word.clone(), (p_word_given_pos / p_word_given_neg).ln());
        }

        let class_log_prior_diff = (positive.len() as f32 / negative.len() as f32).ln();

        SentimentModel {
            word_log_odds,
            class_log_prior_diff,
            neutral_threshold: 0.5,
        }
    }

    /// Returns the predicted sentiment plus a normalized log-odds score
    /// (positive → leans positive, negative → leans negative; magnitude is
    /// roughly a confidence signal, not a calibrated probability).
    pub fn classify(&self, text: &str) -> (Sentiment, f32) {
        let tokens = tokenize(text);
        let mut score = self.class_log_prior_diff;
        let mut matched = 0usize;
        for t in &tokens {
            if let Some(lo) = self.word_log_odds.get(t) {
                score += lo;
                matched += 1;
            }
        }
        if matched == 0 {
            return (Sentiment::Neutral, 0.0);
        }
        // Normalize by matched-token count so long text doesn't out-score
        // short text purely by accumulating more recognized words.
        let normalized = score / matched as f32;
        let sentiment = if normalized > self.neutral_threshold {
            Sentiment::Positive
        } else if normalized < -self.neutral_threshold {
            Sentiment::Negative
        } else {
            Sentiment::Neutral
        };
        (sentiment, normalized)
    }
}

static MODEL: OnceLock<SentimentModel> = OnceLock::new();

/// Returns the process-wide trained classifier, training it on first use and
/// reusing it for every subsequent call — the embedded dataset is trained
/// against exactly once per process, not once per event.
pub fn model() -> &'static SentimentModel {
    MODEL.get_or_init(|| SentimentModel::train(POSITIVE_EXAMPLES, NEGATIVE_EXAMPLES))
}

/// Classifies `text` using the shared process-wide model.
pub fn classify(text: &str) -> (Sentiment, f32) {
    model().classify(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn obviously_positive_text_is_classified_positive() {
        let (s, score) = classify("This is amazing, great work, thank you so much!");
        assert_eq!(s, Sentiment::Positive);
        assert!(score > 0.0);
    }

    #[test]
    fn obviously_negative_text_is_classified_negative() {
        let (s, score) = classify("This is terrible, awful, completely broken garbage");
        assert_eq!(s, Sentiment::Negative);
        assert!(score < 0.0);
    }

    #[test]
    fn text_with_no_matched_vocabulary_is_neutral() {
        let (s, score) = classify("qwertyzxcv blorpfnarg zzzxxxyyy");
        assert_eq!(s, Sentiment::Neutral);
        assert_eq!(score, 0.0);
    }

    #[test]
    fn empty_text_is_neutral_and_does_not_panic() {
        let (s, score) = classify("");
        assert_eq!(s, Sentiment::Neutral);
        assert_eq!(score, 0.0);
    }

    #[test]
    fn classification_is_case_insensitive() {
        let (s1, _) = classify("GREAT WORK, AMAZING JOB");
        let (s2, _) = classify("great work, amazing job");
        assert_eq!(s1, s2);
    }

    #[test]
    fn realistic_wiki_edit_summaries_score_as_expected() {
        let (good, _) = classify("[enwiki] Rust — Editor: Fixed the typo, great catch");
        assert_eq!(good, Sentiment::Positive);
        let (bad, _) = classify("[enwiki] Rust — Editor: Vandalism reverted, please stop this");
        assert_eq!(bad, Sentiment::Negative);
    }

    #[test]
    fn training_completes_quickly_against_the_embedded_dataset() {
        let start = std::time::Instant::now();
        let _ = SentimentModel::train(POSITIVE_EXAMPLES, NEGATIVE_EXAMPLES);
        assert!(
            start.elapsed().as_millis() < 100,
            "training should take well under 100ms"
        );
    }
}
