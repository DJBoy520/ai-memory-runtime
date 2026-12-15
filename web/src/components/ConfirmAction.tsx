import { Alert, App, Input, Modal, Typography } from 'antd';
import { useEffect, useState, type ReactNode } from 'react';
import { getErrorMessage } from '../api';

export interface ConfirmReasonOptions {
  required?: boolean;
  label?: string;
  placeholder?: string;
  minLength?: number;
  maxLength?: number;
}

interface ConfirmActionProps {
  open: boolean;
  onClose: () => void;
  onConfirm: (reason?: string) => Promise<void>;
  title: ReactNode;
  description?: ReactNode;
  warning?: ReactNode;
  okText?: string;
  danger?: boolean;
  reason?: ConfirmReasonOptions;
  extra?: ReactNode;
  successMessage?: string;
}

export default function ConfirmAction({
  open,
  onClose,
  onConfirm,
  title,
  description,
  warning,
  okText = '确认',
  danger = false,
  reason,
  extra,
  successMessage,
}: ConfirmActionProps) {
  const { message } = App.useApp();
  const [reasonText, setReasonText] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (open) {
      setReasonText('');
      setError(null);
      setSubmitting(false);
    }
  }, [open]);

  const handleConfirm = async () => {
    const trimmed = reasonText.trim();
    if (reason?.required && !trimmed) {
      setError(`请填写${reason.label ?? '原因'}`);
      return;
    }
    if (trimmed && reason?.minLength && trimmed.length < reason.minLength) {
      setError(`${reason.label ?? '原因'}至少需要 ${reason.minLength} 个字符`);
      return;
    }
    setError(null);
    setSubmitting(true);
    try {
      await onConfirm(trimmed || undefined);
      if (successMessage) void message.success(successMessage);
      onClose();
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Modal
      open={open}
      title={title}
      okText={okText}
      cancelText="取消"
      okButtonProps={{ danger }}
      confirmLoading={submitting}
      maskClosable={false}
      onOk={() => void handleConfirm()}
      onCancel={() => {
        if (!submitting) onClose();
      }}
    >
      {description ? (
        <Typography.Paragraph type="secondary" className="confirm-description">
          {description}
        </Typography.Paragraph>
      ) : null}
      {warning ? <Alert type="warning" showIcon message={warning} className="confirm-block" /> : null}
      {extra ? <div className="confirm-block">{extra}</div> : null}
      {reason ? (
        <div className="confirm-block">
          <div className="field-label">
            {reason.label ?? '原因'}
            {reason.required ? <span className="required-mark">*</span> : null}
          </div>
          <Input.TextArea
            value={reasonText}
            onChange={(event) => setReasonText(event.target.value)}
            placeholder={reason.placeholder ?? '请填写操作原因（会写入审计日志）'}
            autoSize={{ minRows: 3, maxRows: 6 }}
            maxLength={reason.maxLength ?? 500}
            showCount
            disabled={submitting}
            autoFocus
          />
          {reason.minLength ? (
            <Typography.Text type="secondary" className="field-hint">
              至少 {reason.minLength} 个字符
            </Typography.Text>
          ) : null}
        </div>
      ) : null}
      {error ? <Alert type="error" showIcon message={error} className="confirm-block" /> : null}
    </Modal>
  );
}
