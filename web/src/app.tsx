import { useEffect, useState } from 'react';
import { Configuration } from './configuration/configuration';
import { Overview } from './overview';

export function App() {
  const [configuring, setConfiguring] = useState(() => window.location.hash === '#configuration');

  useEffect(() => {
    function navigate() {
      setConfiguring(window.location.hash === '#configuration');
    }

    window.addEventListener('hashchange', navigate);
    return () => window.removeEventListener('hashchange', navigate);
  }, []);

  return (
    <>
      <header className="masthead">
        <div className="shell masthead-inner">
          <a className="brand" href="#overview">
            <span aria-hidden="true" className="brand-mark" />
            Project Meteor
          </a>
          <nav className="primary-nav" aria-label="Main navigation">
            <a href="#overview" aria-current={configuring ? undefined : 'page'}>
              Overview
            </a>
            <a href="#configuration" aria-current={configuring ? 'page' : undefined}>
              Configuration
            </a>
          </nav>
          <span className="environment">Local environment</span>
        </div>
      </header>
      {!configuring && <Overview />}
      <div hidden={!configuring}>
        <Configuration />
      </div>
    </>
  );
}
