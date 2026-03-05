#!/usr/bin/env python3
"""
===========================================
Verify Model: PhoBERT + BiLSTM (3-class)
Kiểm tra model có hoạt động chính xác không

Labels:
  0: SUPPORT (Được hỗ trợ)
  1: REFUTE (Bị bác bỏ)
  2: NEI (Không đủ thông tin)
===========================================
"""

import os
import sys
import torch
import torch.nn as nn
import re
from transformers import AutoTokenizer, AutoModel
from transformers.modeling_outputs import SequenceClassifierOutput

# =========================
# Configuration
# =========================
MODEL_NAME = "vinai/phobert-base"
MODEL_PATH = os.getenv("MODEL_PATH", "/app/result/phobert_bilstm_checkpoint.pt")
MAX_LENGTH = 256

# 3-class configuration
NUM_LABELS = 3
LSTM_HIDDEN = 256
LSTM_LAYERS = 2
DROPOUT = 0.3

LABEL_NAMES = {0: 'SUPPORT', 1: 'REFUTE', 2: 'NEI'}
LABEL_DISPLAY = {
    0: "SUPPORT ✅ (Được hỗ trợ)",
    1: "REFUTE 🚫 (Bị bác bỏ)",
    2: "NEI ❓ (Không đủ thông tin)"
}


# =========================
# PhoBERT + BiLSTM Model (matching notebook)
# =========================
class PhoBERTBiLSTM(nn.Module):
    """PhoBERT + BiLSTM for Vietnamese Fake News Detection (3-class)"""

    def __init__(self, model_name, num_labels=3, lstm_hidden=256, lstm_layers=2, dropout=0.3):
        super().__init__()

        # Backbone: PhoBERT
        self.backbone = AutoModel.from_pretrained(model_name)
        self.hidden_size = self.backbone.config.hidden_size  # 768

        # BiLSTM layer
        self.bilstm = nn.LSTM(
            input_size=self.hidden_size,
            hidden_size=lstm_hidden,
            num_layers=lstm_layers,
            batch_first=True,
            bidirectional=True,
            dropout=dropout if lstm_layers > 1 else 0
        )

        # Attention layer
        self.attention = nn.Sequential(
            nn.Linear(lstm_hidden * 2, lstm_hidden),
            nn.Tanh(),
            nn.Linear(lstm_hidden, 1),
            nn.Softmax(dim=1)
        )

        # Classification head
        self.classifier = nn.Sequential(
            nn.Dropout(dropout),
            nn.Linear(lstm_hidden * 2, lstm_hidden),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(lstm_hidden, num_labels)
        )

        self.num_labels = num_labels
        self.config = self.backbone.config

    def forward(self, input_ids, attention_mask, labels=None):
        outputs = self.backbone(input_ids=input_ids, attention_mask=attention_mask)
        sequence_output = outputs.last_hidden_state if hasattr(outputs, 'last_hidden_state') else outputs[0]
        
        lstm_out, _ = self.bilstm(sequence_output)
        attention_weights = self.attention(lstm_out)
        context_vector = torch.sum(attention_weights * lstm_out, dim=1)
        logits = self.classifier(context_vector)

        loss = None
        if labels is not None:
            loss_fn = nn.CrossEntropyLoss()
            loss = loss_fn(logits, labels)

        return SequenceClassifierOutput(loss=loss, logits=logits, hidden_states=None, attentions=None)


def load_model_and_tokenizer():
    """Load model và tokenizer"""
    print("=" * 60)
    print("🔄 Loading PhoBERT + BiLSTM Model (3-class)")
    print("=" * 60)
    
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"📱 Device: {device}")
    
    # Load tokenizer
    print(f"📥 Loading tokenizer: {MODEL_NAME}")
    tokenizer = AutoTokenizer.from_pretrained(MODEL_NAME)
    print("✅ Tokenizer loaded!")
    
    # Create model
    print(f"📥 Creating model (num_labels={NUM_LABELS})...")
    model = PhoBERTBiLSTM(
        model_name=MODEL_NAME,
        num_labels=NUM_LABELS,
        lstm_hidden=LSTM_HIDDEN,
        lstm_layers=LSTM_LAYERS,
        dropout=DROPOUT
    )
    
    # Load checkpoint
    if os.path.exists(MODEL_PATH):
        print(f"📥 Loading weights from: {MODEL_PATH}")
        ckpt = torch.load(MODEL_PATH, map_location=device)
        if isinstance(ckpt, dict):
            if "state_dict" in ckpt:
                model.load_state_dict(ckpt["state_dict"], strict=False)
            elif "model_state_dict" in ckpt:
                model.load_state_dict(ckpt["model_state_dict"], strict=False)
            else:
                model.load_state_dict(ckpt, strict=False)
        else:
            model.load_state_dict(ckpt, strict=False)
        print("✅ Model weights loaded!")
    else:
        print(f"⚠️ Model file not found: {MODEL_PATH}")
        print("   Using random weights (predictions will be unreliable)")
    
    model.to(device)
    model.eval()
    
    print(f"✅ Model ready! Labels: {list(LABEL_NAMES.values())}")
    
    return model, tokenizer, device


def predict_single(text, model, tokenizer, device):
    """Predict cho một text đơn lẻ, trả về 3 class probabilities"""
    # Clean text
    text = re.sub(r'\s+', ' ', text).strip()
    
    with torch.no_grad():
        encoding = tokenizer(
            text,
            padding=True,
            truncation=True,
            max_length=MAX_LENGTH,
            return_tensors="pt"
        )
        
        input_ids = encoding['input_ids'].to(device)
        attention_mask = encoding['attention_mask'].to(device)
        
        outputs = model(input_ids=input_ids, attention_mask=attention_mask)
        logits = outputs.logits
        
        # Softmax để lấy probabilities
        probs = torch.softmax(logits, dim=1)[0].cpu().numpy()
        
        # Prediction
        pred_idx = probs.argmax()
        confidence = probs[pred_idx]
        
    return pred_idx, confidence, probs


def main():
    # Load model
    model, tokenizer, device = load_model_and_tokenizer()
    
    # Test samples (format: Statement [SEP] Evidence)
    test_samples = [
        {
            "statement": "Phó Thủ tướng Trần Hồng Hà thay mặt Chính phủ, Thủ tướng Chính phủ chúc mừng Đài Truyền hình Việt Nam.",
            "evidence": "Thay mặt Chính phủ, Thủ tướng Chính phủ, Phó Thủ tướng Trần Hồng Hà chúc mừng Đài Truyền hình Việt Nam.",
            "expected": 0  # SUPPORT
        },
        {
            "statement": "SAWACO thông báo tạm ngừng cung cấp nước từ 12 giờ ngày 25-3.",
            "evidence": "SAWACO thông báo tạm ngừng cung cấp nước từ 22 giờ ngày 25-3.",
            "expected": 1  # REFUTE
        },
        {
            "statement": "Chủ tịch VFF Trần Quốc Tuấn chúc mừng HLV Philippe Troussier tại buổi họp báo ngày 20/2.",
            "evidence": "Chủ tịch VFF Trần Quốc Tuấn chúc mừng HLV Philippe Troussier",
            "expected": 2  # NEI
        }
    ]
    
    print("\n" + "=" * 60)
    print("🧪 TESTING PREDICTIONS (3-class: SUPPORT/REFUTE/NEI)")
    print("=" * 60)
    
    correct = 0
    total = len(test_samples)
    
    for i, sample in enumerate(test_samples, 1):
        text = f"{sample['statement']} [SEP] {sample['evidence']}"
        expected = sample['expected']
        
        pred_idx, confidence, probs = predict_single(text, model, tokenizer, device)
        
        is_correct = pred_idx == expected
        if is_correct:
            correct += 1
        
        print(f"\n📝 Test {i}:")
        print(f"   Statement: {sample['statement'][:70]}...")
        print(f"   Evidence: {sample['evidence'][:70]}...")
        print(f"\n   Probabilities:")
        for j, label_name in LABEL_NAMES.items():
            marker = "←" if j == pred_idx else ""
            print(f"      {label_name}: {probs[j]*100:.2f}% {marker}")
        print(f"\n   Prediction: {LABEL_DISPLAY[pred_idx]} (confidence: {confidence*100:.1f}%)")
        print(f"   Expected:   {LABEL_DISPLAY[expected]}")
        print(f"   Result:     {'✅ CORRECT' if is_correct else '❌ WRONG'}")
    
    print("\n" + "=" * 60)
    print(f"📊 SUMMARY: {correct}/{total} correct ({correct/total*100:.1f}%)")
    print("=" * 60)
    
    # Interactive mode
    print("\n🔄 Interactive Mode - Enter text to predict (Ctrl+C to exit)")
    print("   Format: 'statement [SEP] evidence' OR just text")
    
    try:
        while True:
            text = input("\n📝 Enter text: ").strip()
            if not text:
                continue
            
            pred_idx, confidence, probs = predict_single(text, model, tokenizer, device)
            
            print(f"\n   Probabilities:")
            for j, label_name in LABEL_NAMES.items():
                marker = "←" if j == pred_idx else ""
                print(f"      {label_name}: {probs[j]*100:.2f}% {marker}")
            print(f"\n   📊 Prediction: {LABEL_DISPLAY[pred_idx]}")
            print(f"   📊 Confidence: {confidence*100:.1f}%")
            
    except KeyboardInterrupt:
        print("\n\n👋 Goodbye!")


if __name__ == "__main__":
    main()
