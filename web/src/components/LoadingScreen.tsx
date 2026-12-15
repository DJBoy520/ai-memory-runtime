import { DatabaseOutlined } from '@ant-design/icons';
import { Spin } from 'antd';

export default function LoadingScreen({ label = '正在加载…' }: { label?: string }) {
  return (
    <div className="app-loading">
      <div className="app-loading-mark">
        <DatabaseOutlined />
      </div>
      <Spin size="large" />
      <div className="app-loading-label">{label}</div>
    </div>
  );
}
