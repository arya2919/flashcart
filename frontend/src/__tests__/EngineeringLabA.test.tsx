import '@testing-library/jest-dom/vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, describe, expect, it } from 'vitest';
import LabLayout from '../lab/components/LabLayout';

describe('Engineering Lab Checkpoint 16.A', () => {
  afterEach(() => {
    cleanup();
  });

  it('renders Lab 1 interactive architecture diagram and updates component inspector on click', () => {
    render(
      <MemoryRouter initialEntries={['/lab/architecture']}>
        <Routes>
          <Route path="/lab/*" element={<LabLayout />} />
        </Routes>
      </MemoryRouter>,
    );

    expect(screen.getByRole('heading', { name: /1\. System Architecture/i })).toBeInTheDocument();
    // Default selected component is order-service
    expect(screen.getByRole('heading', { name: 'order-service' })).toBeInTheDocument();

    // Click inventory-service node -> inspector updates
    fireEvent.click(screen.getByRole('button', { name: /inventory-service/i }));
    expect(screen.getByRole('heading', { name: 'inventory-service' })).toBeInTheDocument();
    expect(screen.getByText(/Conditional UPDATE \(0 oversold\)/i)).toBeInTheDocument();
  });

  it('renders Lab 10 Verification Evidence Matrix with working mode filter including NOT VERIFIED', () => {
    render(
      <MemoryRouter initialEntries={['/lab/evidence']}>
        <Routes>
          <Route path="/lab/*" element={<LabLayout />} />
        </Routes>
      </MemoryRouter>,
    );

    expect(
      screen.getByRole('heading', { name: /10\. Verification Evidence Matrix/i }),
    ).toBeInTheDocument();
    expect(screen.getByText(/Phase 14 automated multi-node chaos recovery/i)).toBeInTheDocument();

    // Filter to NOT VERIFIED -> only unverified item remains
    fireEvent.click(screen.getByRole('button', { name: 'NOT VERIFIED' }));
    expect(screen.getByText(/Phase 14 automated multi-node chaos recovery/i)).toBeInTheDocument();
    expect(screen.queryByText(/Zero overselling under 200-way/i)).not.toBeInTheDocument();
  });

  it('renders all newly wired Lab 2..9 sections including honest Performance bottleneck and NOT VERIFIED badge', () => {
    render(
      <MemoryRouter initialEntries={['/lab/performance']}>
        <Routes>
          <Route path="/lab/*" element={<LabLayout />} />
        </Routes>
      </MemoryRouter>,
    );

    expect(
      screen.getByRole('heading', { name: /8\. Performance Dashboard/i }),
    ).toBeInTheDocument();
    expect(screen.getByText(/7\.91 confirmed\/s/i)).toBeInTheDocument();
    expect(screen.getByText(/FAIL \(Bottleneck #1\)/i)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('link', { name: /2\. Concurrency/i }));
    expect(
      screen.getByRole('heading', { name: /2\. Inventory Concurrency/i }),
    ).toBeInTheDocument();
    expect(screen.getByText(/2,397\.1 ops\/s/i)).toBeInTheDocument();
  });
});
