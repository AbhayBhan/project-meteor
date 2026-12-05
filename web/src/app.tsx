import { useEffect, useState } from 'react';
import { Configuration } from './configuration/configuration';
import { Icon } from './icon';
import { Overview } from './overview';

const logo = new URL('./assets/project_meteor_logo.png', import.meta.url).href;

export function App() {
  const [configuring, setConfiguring] = useState(() => window.location.hash === '#configuration');

  useEffect(() => {
    function navigate() {
      setConfiguring(window.location.hash === '#configuration');
    }

    window.addEventListener('hashchange', navigate);
    return () => window.removeEventListener('hashchange', navigate);
  }, []);

  useEffect(() => {
    document.title = configuring ? 'Configuration | Project Meteor' : 'Engine bay | Project Meteor';
    window.scrollTo(0, 0);
  }, [configuring]);

  return (
    <div className="workspace">
      <a
        className="skip-link"
        href={configuring ? '#configuration-content' : '#overview-content'}
        onClick={(event) => {
          event.preventDefault();
          const contentID = configuring ? 'configuration-content' : 'overview-content';
          document.getElementById(contentID)?.focus();
        }}
      >
        Skip to content
      </a>
      <header className="sidebar">
        <a className="brand" href="#overview">
          <img src={logo} alt="" width="44" height="44" />
          <span>Project Meteor</span>
        </a>
        <div className="sidebar-menu">
          <p className="sidebar-label">Workspace</p>
          <nav className="primary-nav" aria-label="Main navigation">
            <a href="#overview" aria-current={configuring ? undefined : 'page'}>
              <Icon name="overview" />
              Overview
            </a>
            <a href="#configuration" aria-current={configuring ? 'page' : undefined}>
              <Icon name="configuration" />
              Configuration
            </a>
          </nav>
        </div>
      </header>
      <div className="workspace-content">
        <div className="topbar">
          <span>Engine bay</span>
          <Icon name="chevron" />
          <strong>{configuring ? 'Configuration' : 'Overview'}</strong>
        </div>
        {!configuring && <Overview />}
        <div hidden={!configuring}>
          <Configuration />
        </div>
      </div>
    </div>
  );
}
