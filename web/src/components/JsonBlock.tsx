import { CopyOutlined } from '@ant-design/icons';
import { App, Button } from 'antd';
import { copyTextToClipboard, prettyJson } from '../utils';

interface JsonBlockProps {
  value: unknown;
  maxHeight?: number;
  emptyText?: string;
}

export default function JsonBlock({ value, maxHeight = 360, emptyText = '—' }: JsonBlockProps) {
  const { message } = App.useApp();
  const text = prettyJson(value);
  const isEmpty = text === '—';

  const copy = async () => {
    if (isEmpty) return;
    if (await copyTextToClipboard(text)) {
      void message.success('已复制到剪贴板');
    } else {
      void message.error('复制失败，请手动选择文本');
    }
  };

  return (
    <div className="json-wrap">
      <pre className="json-block" style={{ maxHeight }}>
        {isEmpty ? emptyText : text}
      </pre>
      {!isEmpty ? (
        <Button
          className="json-copy"
          size="small"
          type="text"
          icon={<CopyOutlined />}
          onClick={() => void copy()}
        >
          复制
        </Button>
      ) : null}
    </div>
  );
}
