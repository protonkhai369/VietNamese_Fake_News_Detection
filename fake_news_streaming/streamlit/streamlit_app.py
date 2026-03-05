#!/usr/bin/env python3
"""
===========================================
Vietnamese Fake News Detection - Streamlit Dashboard
3-CLASS CLASSIFICATION: SUPPORT / REFUTE / NEI
===========================================
"""

import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import psycopg2
from datetime import datetime, timedelta
import time
import torch
import torch.nn as nn
from transformers import AutoTokenizer, AutoModel
from transformers.modeling_outputs import SequenceClassifierOutput
import os
import re

# ============================================
# Page Configuration
# ============================================
st.set_page_config(
    page_title="🔍 Vietnamese Fake News Detection",
    page_icon="📰",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        font-weight: bold;
        color: #1E88E5;
        text-align: center;
        margin-bottom: 2rem;
    }
    
    [data-testid="stMetric"] {
        background: linear-gradient(135deg, #1e3a5f 0%, #2d5a87 100%);
        padding: 1.2rem;
        border-radius: 0.8rem;
        border: 1px solid #3d7ab5;
        box-shadow: 0 4px 6px rgba(0, 0, 0, 0.3);
    }
    
    [data-testid="stMetric"] label {
        color: #ffffff !important;
        font-weight: 600 !important;
    }
    
    [data-testid="stMetric"] [data-testid="stMetricValue"] {
        color: #4fc3f7 !important;
        font-weight: bold !important;
        font-size: 1.8rem !important;
    }
    
    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, #1a237e 0%, #283593 100%);
    }
    
    .stSubheader, h2, h3 {
        color: #1565c0 !important;
        border-bottom: 2px solid #1565c0;
        padding-bottom: 0.5rem;
    }
</style>
""", unsafe_allow_html=True)

# ============================================
# Label Configuration (3-class)
# ============================================
NUM_LABELS = 3
LABEL_NAMES = {0: 'SUPPORT', 1: 'REFUTE', 2: 'NEI'}
LABEL_DISPLAY = {
    0: "✅ SUPPORT (Được hỗ trợ)",
    1: "🚫 REFUTE (Bị bác bỏ)",
    2: "❓ NEI (Không đủ thông tin)"
}
LABEL_COLORS = {
    0: '#00C851',  # Green - SUPPORT
    1: '#ff4444',  # Red - REFUTE
    2: '#ffbb33'   # Orange - NEI
}

# ============================================
# Database Connection
# ============================================
def get_db_connection():
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=os.getenv("POSTGRES_DB", "airflow"),
            user=os.getenv("POSTGRES_USER", "airflow"),
            password=os.getenv("POSTGRES_PASSWORD", "airflow"),
            connect_timeout=5
        )
        return conn
    except Exception as e:
        st.error(f"❌ Cannot connect to database: {e}")
        return None


def execute_query(query: str) -> pd.DataFrame:
    conn = None
    try:
        conn = get_db_connection()
        if conn:
            df = pd.read_sql(query, conn)
            return df
    except Exception as e:
        st.error(f"❌ Query error: {e}")
    finally:
        if conn:
            try:
                conn.close()
            except:
                pass
    return pd.DataFrame()


# ============================================
# PhoBERT + BiLSTM Model (3-class, matching notebook)
# ============================================
class PhoBERTBiLSTM(nn.Module):
    """PhoBERT + BiLSTM for Vietnamese Fake News Detection (3-class)"""

    def __init__(self, model_name, num_labels=3, lstm_hidden=256, lstm_layers=2, dropout=0.3):
        super().__init__()
        self.backbone = AutoModel.from_pretrained(model_name)
        self.hidden_size = self.backbone.config.hidden_size

        self.bilstm = nn.LSTM(
            input_size=self.hidden_size,
            hidden_size=lstm_hidden,
            num_layers=lstm_layers,
            batch_first=True,
            bidirectional=True,
            dropout=dropout if lstm_layers > 1 else 0
        )

        self.attention = nn.Sequential(
            nn.Linear(lstm_hidden * 2, lstm_hidden),
            nn.Tanh(),
            nn.Linear(lstm_hidden, 1),
            nn.Softmax(dim=1)
        )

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


@st.cache_resource
def load_model():
    """Load PhoBERT + BiLSTM model (3-class)"""
    try:
        device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
        model_name = "vinai/phobert-base"
        
        tokenizer = AutoTokenizer.from_pretrained(model_name)
        
        model = PhoBERTBiLSTM(
            model_name=model_name,
            num_labels=NUM_LABELS,
            lstm_hidden=256,
            lstm_layers=2,
            dropout=0.3
        )
        
        model_path = os.getenv("MODEL_PATH", "/app/result/phobert_bilstm_checkpoint.pt")
        if os.path.exists(model_path):
            ckpt = torch.load(model_path, map_location=device)
            if isinstance(ckpt, dict):
                if "state_dict" in ckpt:
                    model.load_state_dict(ckpt["state_dict"], strict=False)
                elif "model_state_dict" in ckpt:
                    model.load_state_dict(ckpt["model_state_dict"], strict=False)
                else:
                    model.load_state_dict(ckpt, strict=False)
            else:
                model.load_state_dict(ckpt, strict=False)
            st.sidebar.success("✅ Model loaded: PhoBERT + BiLSTM (3-class)")
        else:
            st.sidebar.warning(f"⚠️ Model not found: {model_path}")
        
        model.to(device)
        model.eval()
        
        return model, tokenizer, device
    except Exception as e:
        st.error(f"❌ Cannot load model: {e}")
        return None, None, None


def predict_single(text: str, model, tokenizer, device, max_length=256) -> tuple:
    """Predict cho một text - trả về 3 class probabilities"""
    try:
        text = re.sub(r'\s+', ' ', text).strip()
        
        with torch.no_grad():
            encoding = tokenizer(
                text,
                padding=True,
                truncation=True,
                max_length=max_length,
                return_tensors="pt"
            )
            
            input_ids = encoding['input_ids'].to(device)
            attention_mask = encoding['attention_mask'].to(device)
            
            outputs = model(input_ids=input_ids, attention_mask=attention_mask)
            logits = outputs.logits
            
            probs = torch.softmax(logits, dim=1)[0].cpu().numpy()
            pred_idx = int(probs.argmax())
            confidence = float(probs[pred_idx])
        
        return pred_idx, confidence, probs
    except Exception as e:
        return 2, 0.33, np.array([0.33, 0.33, 0.34])


# ============================================
# Dashboard Components
# ============================================
def render_header():
    st.markdown('<h1 class="main-header">🔍 Vietnamese Fake News Detection</h1>', 
                unsafe_allow_html=True)
    st.markdown("**3-Class Classification:** SUPPORT | REFUTE | NEI")
    st.markdown("---")


def render_metrics():
    """Render metrics tổng quan (3-class)"""
    query = """
    SELECT 
        COUNT(*) as total,
        SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END) as support,
        SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END) as refute,
        SUM(CASE WHEN prediction = 2 THEN 1 ELSE 0 END) as nei,
        AVG(confidence) as avg_conf
    FROM fake_news_predictions
    """
    df = execute_query(query)
    
    col1, col2, col3, col4, col5 = st.columns(5)
    
    if not df.empty and df.iloc[0]['total'] > 0:
        total = int(df.iloc[0]['total'])
        support = int(df.iloc[0]['support'] or 0)
        refute = int(df.iloc[0]['refute'] or 0)
        nei = int(df.iloc[0]['nei'] or 0)
        avg_conf = float(df.iloc[0]['avg_conf'] or 0)
        
        with col1:
            st.metric("📊 Tổng bài viết", f"{total:,}")
        with col2:
            st.metric("✅ SUPPORT", f"{support:,}", 
                     delta=f"{support/total*100:.1f}%" if total > 0 else "0%")
        with col3:
            st.metric("🚫 REFUTE", f"{refute:,}",
                     delta=f"{refute/total*100:.1f}%" if total > 0 else "0%",
                     delta_color="inverse")
        with col4:
            st.metric("❓ NEI", f"{nei:,}",
                     delta=f"{nei/total*100:.1f}%" if total > 0 else "0%",
                     delta_color="off")
        with col5:
            st.metric("🎯 Độ tin cậy TB", f"{avg_conf:.2%}")
    else:
        with col1:
            st.metric("📊 Tổng bài viết", "0")
        with col2:
            st.metric("✅ SUPPORT", "0")
        with col3:
            st.metric("🚫 REFUTE", "0")
        with col4:
            st.metric("❓ NEI", "0")
        with col5:
            st.metric("🎯 Độ tin cậy TB", "N/A")


def render_realtime_chart():
    """Render biểu đồ real-time (3-class)"""
    st.subheader("📈 Thống kê theo thời gian")
    
    query = """
    SELECT 
        DATE_TRUNC('hour', processed_at) as hour,
        COUNT(*) as total,
        SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END) as support,
        SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END) as refute,
        SUM(CASE WHEN prediction = 2 THEN 1 ELSE 0 END) as nei
    FROM fake_news_predictions
    GROUP BY DATE_TRUNC('hour', processed_at)
    ORDER BY hour
    """
    df = execute_query(query)
    
    if not df.empty:
        fig = make_subplots(
            rows=1, cols=2,
            subplot_titles=("Số lượng theo giờ", "Phân bố theo Label"),
            specs=[[{"type": "scatter"}, {"type": "pie"}]]
        )
        
        # Line chart - 3 classes
        fig.add_trace(
            go.Scatter(x=df['hour'], y=df['support'], name='SUPPORT', 
                      line=dict(color='#00C851', width=3)),
            row=1, col=1
        )
        fig.add_trace(
            go.Scatter(x=df['hour'], y=df['refute'], name='REFUTE', 
                      line=dict(color='#ff4444', width=3)),
            row=1, col=1
        )
        fig.add_trace(
            go.Scatter(x=df['hour'], y=df['nei'], name='NEI', 
                      line=dict(color='#ffbb33', width=3)),
            row=1, col=1
        )
        
        # Pie chart - 3 classes
        total_support = df['support'].sum()
        total_refute = df['refute'].sum()
        total_nei = df['nei'].sum()
        fig.add_trace(
            go.Pie(
                labels=['SUPPORT', 'REFUTE', 'NEI'],
                values=[total_support, total_refute, total_nei],
                marker_colors=['#00C851', '#ff4444', '#ffbb33'],
                hole=0.4
            ),
            row=1, col=2
        )
        
        fig.update_layout(height=400, showlegend=True)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("📊 Chưa có dữ liệu để hiển thị")


def render_recent_predictions():
    """Render bảng predictions gần đây (3-class)"""
    st.subheader("📝 Dự đoán gần đây")
    
    query = """
    SELECT 
        news_id,
        LEFT(text, 200) as content,
        ground_truth,
        ground_truth_label,
        prediction,
        prediction_label,
        confidence,
        processed_at
    FROM fake_news_predictions
    ORDER BY processed_at DESC
    LIMIT 50
    """
    df = execute_query(query)
    
    if not df.empty:
        # Format columns
        df['Kết quả'] = df.apply(
            lambda row: f"{LABEL_DISPLAY.get(row['prediction'], 'N/A')}", axis=1
        )
        df['Label gốc'] = df.apply(
            lambda row: LABEL_NAMES.get(row['ground_truth'], 'N/A') if pd.notna(row['ground_truth']) else 'N/A', 
            axis=1
        )
        df['Độ tin cậy'] = df['confidence'].apply(lambda x: f"{x:.2%}" if pd.notna(x) else "N/A")
        df['Thời gian'] = pd.to_datetime(df['processed_at']).dt.strftime('%H:%M:%S %d/%m')
        
        st.dataframe(
            df[['content', 'Kết quả', 'Label gốc', 'Độ tin cậy', 'Thời gian']].rename(
                columns={'content': 'Nội dung'}
            ),
            use_container_width=True,
            height=500
        )
    else:
        st.info("📝 Chưa có dự đoán nào")


def render_demo_section():
    """Render section demo nhập text (3-class)"""
    st.subheader("🧪 Demo: Kiểm tra tin (Statement + Evidence)")
    
    model, tokenizer, device = load_model()
    
    # Sample texts
    sample_texts = [
        {
            "name": "Chọn một ví dụ...",
            "statement": "",
            "evidence": ""
        },
        {
            "name": "Ví dụ SUPPORT",
            "statement": "Phó Thủ tướng Trần Hồng Hà thay mặt Chính phủ, Thủ tướng Chính phủ chúc mừng Đài Truyền hình Việt Nam.",
            "evidence": "Thay mặt Chính phủ, Thủ tướng Chính phủ, Phó Thủ tướng Trần Hồng Hà chúc mừng Đài Truyền hình Việt Nam."
        },
        {
            "name": "Ví dụ REFUTE",
            "statement": "SAWACO thông báo tạm ngừng cung cấp nước từ 12 giờ ngày 25-3.",
            "evidence": "SAWACO thông báo tạm ngừng cung cấp nước từ 22 giờ ngày 25-3."
        },
        {
            "name": "Ví dụ NEI",
            "statement": "Chủ tịch VFF Trần Quốc Tuấn chúc mừng HLV Philippe Troussier tại buổi họp báo ngày 20/2.",
            "evidence": "Chủ tịch VFF Trần Quốc Tuấn chúc mừng HLV Philippe Troussier"
        }
    ]
    
    selected = st.selectbox("📋 Chọn ví dụ có sẵn:", [s["name"] for s in sample_texts])
    
    selected_sample = next((s for s in sample_texts if s["name"] == selected), sample_texts[0])
    
    col1, col2 = st.columns(2)
    with col1:
        statement = st.text_area("📝 Statement (Phát biểu):", 
                                  value=selected_sample["statement"], 
                                  height=120,
                                  placeholder="Nhập câu phát biểu cần kiểm tra...")
    with col2:
        evidence = st.text_area("📄 Evidence (Bằng chứng):", 
                                 value=selected_sample["evidence"], 
                                 height=120,
                                 placeholder="Nhập bằng chứng để đối chiếu...")
    
    col1, col2, col3 = st.columns([1, 1, 2])
    
    with col1:
        if st.button("🔍 Kiểm tra", type="primary", use_container_width=True):
            if statement and evidence and model:
                with st.spinner("Đang phân tích..."):
                    # Combine text như notebook
                    combined_text = f"{statement.strip()} [SEP] {evidence.strip()}"
                    prediction, confidence, probs = predict_single(combined_text, model, tokenizer, device)
                    
                    st.markdown("---")
                    
                    # Display probabilities
                    st.markdown("### 📊 Kết quả phân tích")
                    
                    prob_cols = st.columns(3)
                    for i, (label_id, label_name) in enumerate(LABEL_NAMES.items()):
                        with prob_cols[i]:
                            prob = probs[label_id] * 100
                            color = LABEL_COLORS[label_id]
                            is_selected = (label_id == prediction)
                            st.markdown(f"""
                            <div style="
                                background: {'linear-gradient(135deg, ' + color + '22, ' + color + '44)' if is_selected else '#f0f0f0'};
                                border: 3px solid {color if is_selected else '#ccc'};
                                border-radius: 10px;
                                padding: 15px;
                                text-align: center;
                            ">
                                <h3 style="color: {color}; margin: 0;">{label_name}</h3>
                                <h2 style="margin: 5px 0;">{prob:.1f}%</h2>
                                {'<p style="color: ' + color + '; font-weight: bold;">✓ Kết quả</p>' if is_selected else ''}
                            </div>
                            """, unsafe_allow_html=True)
                    
                    # Main result
                    st.markdown("---")
                    if prediction == 0:
                        st.success(f"""
                        ## ✅ SUPPORT (Được hỗ trợ)
                        **Độ tin cậy:** {confidence:.2%}
                        
                        Statement được hỗ trợ bởi Evidence!
                        """)
                    elif prediction == 1:
                        st.error(f"""
                        ## 🚫 REFUTE (Bị bác bỏ)
                        **Độ tin cậy:** {confidence:.2%}
                        
                        ⚠️ Statement bị bác bỏ bởi Evidence!
                        """)
                    else:
                        st.warning(f"""
                        ## ❓ NEI (Không đủ thông tin)
                        **Độ tin cậy:** {confidence:.2%}
                        
                        Evidence không đủ để xác nhận hoặc bác bỏ Statement.
                        """)
            else:
                st.warning("⚠️ Vui lòng nhập cả Statement và Evidence")
    
    with col2:
        if st.button("🔄 Xóa", use_container_width=True):
            st.rerun()


def render_sidebar():
    """Render sidebar (3-class)"""
    with st.sidebar:
        st.image("https://img.icons8.com/color/96/000000/news.png", width=80)
        st.title("⚙️ Cài đặt")
        
        st.markdown("---")
        
        auto_refresh = st.checkbox("🔄 Tự động refresh", value=True)
        refresh_interval = st.slider("Thời gian refresh (giây)", 10, 60, 30)
        
        st.markdown("---")
        
        st.markdown("### 📊 Thông tin hệ thống")
        st.info("""
        - **Model:** PhoBERT + BiLSTM
        - **Labels:** SUPPORT / REFUTE / NEI
        - **Tokenizer:** vinai/phobert-base
        - **Framework:** PyTorch + Spark
        - **Streaming:** Kafka
        """)
        
        st.markdown("---")
        
        st.markdown("### 🏷️ Label Description")
        st.markdown("""
        - **SUPPORT**: Statement được hỗ trợ bởi Evidence
        - **REFUTE**: Statement bị bác bỏ bởi Evidence  
        - **NEI**: Không đủ thông tin để xác định
        """)
        
        st.markdown("---")
        
        try:
            conn = get_db_connection()
            if conn:
                st.success("✅ Database: Connected")
                conn.close()
            else:
                st.error("❌ Database: Disconnected")
        except:
            st.error("❌ Database: Disconnected")
        
        return auto_refresh, refresh_interval


def render_model_accuracy():
    """Render phần đánh giá accuracy của model (3-class)"""
    st.subheader("🎯 Đánh giá Accuracy Model (3-class)")
    
    query = """
    SELECT 
        ground_truth,
        prediction,
        confidence
    FROM fake_news_predictions
    WHERE ground_truth IS NOT NULL AND ground_truth >= 0
    """
    df = execute_query(query)
    
    if df.empty or len(df) == 0:
        st.warning("⚠️ Chưa có dữ liệu có label gốc để đánh giá accuracy.")
        return
    
    # Tính accuracy 3-class
    total = len(df)
    correct = (df['prediction'] == df['ground_truth']).sum()
    accuracy = correct / total if total > 0 else 0
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.metric("🎯 Overall Accuracy", f"{accuracy:.2%}", delta=f"{total} samples", delta_color="off")
    
    with col2:
        # Per-class accuracy
        st.markdown("### 📊 Per-class Accuracy")
        for label_id, label_name in LABEL_NAMES.items():
            subset = df[df['ground_truth'] == label_id]
            if len(subset) > 0:
                class_correct = (subset['prediction'] == label_id).sum()
                class_acc = class_correct / len(subset)
                st.markdown(f"**{label_name}:** {class_acc:.2%} ({class_correct}/{len(subset)})")
    
    # Confusion Matrix (3x3)
    st.markdown("### 📋 Confusion Matrix (3x3)")
    
    cm = np.zeros((3, 3), dtype=int)
    for _, row in df.iterrows():
        gt = int(row['ground_truth'])
        pred = int(row['prediction'])
        if 0 <= gt < 3 and 0 <= pred < 3:
            cm[gt, pred] += 1
    
    labels = ['SUPPORT', 'REFUTE', 'NEI']
    fig = go.Figure(data=go.Heatmap(
        z=cm,
        x=[f'Predicted {l}' for l in labels],
        y=[f'Actual {l}' for l in labels],
        colorscale='Blues',
        text=cm,
        texttemplate="%{text}",
        textfont={"size": 16},
    ))
    fig.update_layout(
        title='Confusion Matrix (3-class)',
        xaxis_title='Dự đoán',
        yaxis_title='Thực tế',
        height=400
    )
    st.plotly_chart(fig, use_container_width=True)


# ============================================
# Main App
# ============================================
def main():
    render_header()
    auto_refresh, refresh_interval = render_sidebar()
    
    tab1, tab2, tab3 = st.tabs(["📊 Dashboard", "🧪 Demo", "📈 Analytics"])
    
    with tab1:
        render_metrics()
        st.markdown("---")
        render_realtime_chart()
        st.markdown("---")
        render_recent_predictions()
    
    with tab2:
        render_demo_section()
    
    with tab3:
        st.subheader("📈 Phân tích chi tiết")
        render_model_accuracy()
        
        st.markdown("---")
        
        # Confidence distribution
        query = """
        SELECT confidence, prediction_label 
        FROM fake_news_predictions
        """
        df = execute_query(query)
        
        if not df.empty:
            fig = px.histogram(
                df, x='confidence', color='prediction_label',
                color_discrete_map={'SUPPORT': '#00C851', 'REFUTE': '#ff4444', 'NEI': '#ffbb33'},
                labels={'prediction_label': 'Label', 'confidence': 'Độ tin cậy'},
                title='Phân bố độ tin cậy theo Label',
                nbins=50
            )
            st.plotly_chart(fig, use_container_width=True)
    
    if auto_refresh:
        time.sleep(refresh_interval)
        st.rerun()


if __name__ == "__main__":
    main()
